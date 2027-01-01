#include "broker/follower.h"

#include <fcntl.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client/client.h"
#include "common/error.h"
#include "common/file.h"

namespace mk {
namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr milliseconds kLookForTopics{500};
constexpr milliseconds kRetryPause{200};
constexpr uint32_t kFetchWaitMs = 1'000;
constexpr uint32_t kFetchBytes = 1024 * 1024;  // per partition
constexpr uint32_t kCopiersPerTopic = 4;

std::string text_of(uint64_t number) {
    return std::to_string(number);
}

}  // namespace

uint64_t follower_number(const std::filesystem::path& data_dir) {
    const std::filesystem::path path = data_dir / "follower.id";
    uint64_t number = 0;
    if (std::filesystem::exists(path)) {
        const UniqueFd fd = open_file(path, O_RDONLY);
        const std::string text = read_slice({nullptr, fd.get(), 0, file_size(fd.get())});
        const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number);
        if (error == std::errc() && number != 0 && text.substr(static_cast<size_t>(end - text.data())) == "\n") {
            return number;
        }
    }
    // A new number in place of an unreadable one is harmless: to the leader it
    // is a new follower, whose reports are checked like any other's.
    std::random_device random;
    do {
        number = uint64_t{random()} << 32 | random();
    } while (number == 0);
    write_file_atomically(path, text_of(number) + "\n");
    return number;
}

struct Follower::Impl {
    // One partition being copied. Only one thread touches it.
    struct Copy {
        uint32_t partition = 0;
        std::string name{};  // for messages
        Log* log = nullptr;
        bool stopped = false;            // a person has to decide
        Clock::time_point not_before{};  // after something went wrong
    };

    Impl(LeaderAddress address, uint64_t own_number, TopicManager& own_topics)
        : leader(std::move(address)), number(own_number), topics(own_topics) {}

    ~Impl() {
        {
            std::lock_guard lock(mutex);
            stopping = true;
        }
        stop_now.notify_all();
        if (finder.joinable()) finder.join();
        for (auto& [name, threads] : copiers) {
            for (std::thread& thread : threads) thread.join();
        }
    }

    client::Client connect() const {
        client::ClientOptions options;
        options.host = leader.host;
        options.port = leader.port;
        options.cancelled = &stopping;
        return client::Client(options);
    }

    void sleep(milliseconds time) {
        std::unique_lock lock(mutex);
        stop_now.wait_for(lock, time, [this] { return stopping.load(); });
    }

    // Prints what is wrong with something, but not the same again each time.
    // An empty `problem` means that all is well.
    void report(const std::string& what, const std::string& problem) {
        if (stopping) return;
        std::lock_guard lock(mutex);
        std::string& last = reported[what];
        if (last == problem) return;
        last = problem;
        std::fprintf(stderr, "%s: %s\n", what.c_str(), problem.empty() ? "all is well again" : problem.c_str());
    }

    void find_topics() {
        const std::string what = "leader " + leader.host + ":" + std::to_string(leader.port);
        client::Client client = connect();
        while (!stopping) {
            try {
                for (const protocol::TopicInfo& info : client.list_topics(number)) start_copying(info);
                report(what, "");
            } catch (const std::exception& e) {
                report(what, e.what());
            }
            sleep(kLookForTopics);
        }
    }

    void start_copying(const protocol::TopicInfo& info) {
        // Each of them flushes one partition after the other, so a single one
        // would be slower than a leader that flushes several at once.
        const uint32_t count = std::min(info.config.partitions, kCopiersPerTopic);
        std::vector<std::thread>& threads = copiers[info.name];
        if (threads.size() == count) return;
        const std::string what = "topic " + info.name.substr(0, 200);
        try {
            auto topic = topics.find(info.name);
            if (!topic) topic = topics.create(info.name, info.config);
            if (topic->config != info.config) {
                throw Error(ErrorCode::kInvalidArgument, "not copied, because it has other settings on the leader");
            }
            while (threads.size() < count) {
                const auto index = static_cast<uint32_t>(threads.size());
                threads.emplace_back([this, topic, index, count] { copy_topic(*topic, index, count); });
            }
            report(what, "");
        } catch (const std::exception& e) {
            report(what, e.what());
        }
    }

    // Copies every partition with partition % count == index, as if the threads
    // were consumers of one group.
    void copy_topic(const Topic& topic, uint32_t index, uint32_t count) {
        const std::string what = "topic " + topic.name + " (" + text_of(index + 1) + " of " + text_of(count) + ")";
        std::vector<Copy> copies;
        for (uint32_t p = index; p < topic.partitions.size(); p += count) {
            copies.push_back({p, topic.name + "/" + std::to_string(p), topic.partitions[p].get()});
        }
        client::Client client = connect();
        for (size_t first = 0; !stopping; ++first) {
            protocol::FetchRequest request;
            request.topic = topic.name;
            request.follower = number;
            request.max_wait_ms = kFetchWaitMs;
            request.max_bytes = kFetchBytes;
            for (size_t i = 0; i < copies.size(); ++i) {
                // Another one goes first each time, because an answer has room
                // for only so many.
                Copy& copy = copies[(first + i) % copies.size()];
                if (copy.stopped || Clock::now() < copy.not_before) continue;
                attempt(copy, [&] {
                    const uint64_t next = copy.log->end_offset();
                    request.positions.push_back({copy.partition, next, copy.log->checksum_before(next).value_or(0)});
                });
            }
            if (request.positions.empty()) {
                sleep(kRetryPause);
                continue;
            }
            try {
                const protocol::FetchResponse response = client.fetch(request);
                report(what, "");
                for (const protocol::FetchedPartition& fetched : response.partitions) {
                    Copy& copy = copies.at(fetched.partition / count);
                    if (copy.partition != fetched.partition) {
                        throw Error(ErrorCode::kInternal, "the leader sent a partition that nobody asked for");
                    }
                    attempt(copy, [&] { take(copy, fetched); });
                }
            } catch (const client::ConnectionError&) {
                sleep(kRetryPause);  // find_topics() notices it too, and says so
            } catch (const std::exception& e) {
                report(what, e.what());
                sleep(kRetryPause);
            }
        }
    }

    // One partition's trouble must not hold up the others.
    template <typename Action>
    void attempt(Copy& copy, Action&& action) {
        try {
            action();
            if (!copy.stopped) report(copy.name, "");
        } catch (const std::exception& e) {
            report(copy.name, e.what());
            copy.not_before = Clock::now() + kRetryPause;
        }
    }

    // Saves what came, or finds out why nothing did.
    void take(Copy& copy, const protocol::FetchedPartition& fetched) {
        Log& log = *copy.log;
        const uint64_t next = log.end_offset();
        if (fetched.error == ErrorCode::kNone) {
            log.append_copy(fetched.records);
            return;
        }
        if (fetched.error == ErrorCode::kOffsetOutOfRange && next < fetched.start_offset) {
            // What we need next is gone. A log cannot have a gap, so what is
            // before it has to go as well; the leader has deleted that too.
            const uint64_t start = log.start_offset();
            log.restart_at(fetched.start_offset);
            std::fprintf(stderr,
                         "%s: too far behind, the leader has deleted what comes next; "
                         "deleted the own messages %s to %s and continued at %s\n",
                         copy.name.c_str(), text_of(start).c_str(), text_of(next).c_str(),
                         text_of(fetched.start_offset).c_str());
            return;
        }
        const bool longer = fetched.error == ErrorCode::kOffsetOutOfRange && next > fetched.end_offset;
        if (longer || fetched.error == ErrorCode::kLogsDiffer) {
            // The leader has lost something, or it is the wrong leader. Either
            // way this may be the only copy of messages that were confirmed.
            copy.stopped = true;
            report(copy.name,
                   "STOPPED COPYING. " +
                       (longer ? "This copy goes up to " + text_of(next) + ", but the leader's log only to " +
                                     text_of(fetched.end_offset)
                               : "The last message here, " + text_of(next - 1) + ", is a different one on the leader") +
                       ". Nothing was deleted. See \"longer or different\" in docs/REPLICATION.md.");
            return;
        }
        throw Error(fetched.error, "the leader says: " + std::string(error_name(fetched.error)));
    }

    const LeaderAddress leader;
    const uint64_t number;
    TopicManager& topics;

    std::mutex mutex;
    std::condition_variable stop_now;
    std::atomic<bool> stopping{false};
    std::map<std::string, std::string> reported;

    std::map<std::string, std::vector<std::thread>> copiers;  // by topic; only find_topics() adds to it
    std::thread finder;
};

Follower::Follower(LeaderAddress leader, uint64_t number, TopicManager& topics)
    : impl_(std::make_unique<Impl>(std::move(leader), number, topics)) {
    impl_->finder = std::thread([impl = impl_.get()] { impl->find_topics(); });
}

Follower::~Follower() = default;

}  // namespace mk
