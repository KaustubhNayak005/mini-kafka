#include "client/consumer.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <optional>
#include <string_view>
#include <thread>

#include "client/connection.h"

namespace mk::client {
namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

// How long a new consumer waits for its predecessor's partitions: the broker
// needs a moment to notice that a consumer has gone.
constexpr milliseconds kTakeoverTime{2'000};

// run() never waits longer than this in one go, so that it notices `stop`.
constexpr milliseconds kStopCheck{250};

}  // namespace

struct Consumer::Impl {
    struct Partition {
        uint32_t id = 0;
        uint64_t position = 0;           // the next message to ask for
        uint64_t failing_offset = 0;     // the message that `failures` is about
        uint32_t failures = 0;           // how often it has failed, as far as we know
        Clock::time_point paused_until;  // after a failure
    };

    explicit Impl(ConsumerOptions o) : options(std::move(o)), connection(options.client) {}

    bool stopping() const { return stop != nullptr && stop->load(); }

    void sleep(milliseconds time) const {
        const Clock::time_point end = Clock::now() + time;
        while (!stopping() && Clock::now() < end) {
            std::this_thread::sleep_for(
                std::min<Clock::duration>(end - Clock::now(), stop != nullptr ? milliseconds(10) : time));
        }
    }

    Partition& find(uint32_t id) {
        for (Partition& p : partitions) {
            if (p.id == id) return p;
        }
        throw Error(ErrorCode::kNotOwner, "partition " + std::to_string(id) + " is not assigned to this consumer");
    }

    // Gets our partitions and where to continue in each. Tries again for a
    // while if we were connected before. False only if we were told to stop.
    bool join() {
        const milliseconds patience =
            has_joined ? options.rejoin_timeout : std::min(options.rejoin_timeout, kTakeoverTime);
        while (true) {
            if (stopping()) return false;
            try {
                protocol::JoinGroupRequest request;
                request.group = options.group;
                request.topic = options.topic;
                request.member_index = options.member_index;
                request.member_count = options.member_count;
                const protocol::JoinGroupResponse response = connection.call(request);
                partitions.clear();
                for (const auto& a : response.assignments) {
                    partitions.push_back({a.partition, a.offset, a.offset, a.attempts, {}});
                }
                joined = has_joined = true;
                ++joins;
                return true;
            } catch (const ConnectionError&) {
                // Never got through at all: more likely a wrong address than
                // a broker that is restarting, so say so at once.
                if (!has_joined || !worth_waiting(patience)) throw;
            } catch (const Error& e) {
                if (e.code() != ErrorCode::kPartitionOwned || !worth_waiting(patience)) throw;
            }
        }
    }

    // Counts from the first failure in a row. Pauses, a little longer each time.
    bool worth_waiting(milliseconds patience) {
        if (!trouble_since) {
            trouble_since = Clock::now();
            pause = milliseconds(10);
        }
        if (Clock::now() - *trouble_since >= patience) {
            trouble_since.reset();
            return false;
        }
        sleep(pause);
        pause = std::min(pause * 2, milliseconds(500));
        return true;
    }

    // Call from a catch block after the connection or our partitions were lost.
    void lost() {
        joined = false;
        if (!worth_waiting(options.rejoin_timeout)) throw;
    }

    std::vector<Message> poll() {
        if (!joined && !join()) return {};

        milliseconds wait = options.max_wait;
        if (stop != nullptr) wait = std::min(wait, kStopCheck);
        const Clock::time_point now = Clock::now();
        std::optional<Clock::time_point> next_retry;
        protocol::FetchRequest request;
        const auto collect = [&](Clock::time_point time) {
            next_retry.reset();
            for (size_t i = 0; i < partitions.size(); ++i) {
                // Start with a different one each time, or a busy partition
                // could use up the size limit of every answer.
                const Partition& p = partitions[(first + i) % partitions.size()];
                if (p.paused_until <= time) {
                    request.positions.push_back({p.id, p.position});
                } else {
                    next_retry = std::min(next_retry.value_or(p.paused_until), p.paused_until);
                }
            }
        };
        collect(now);
        if (request.positions.empty()) {
            const Clock::time_point wake = std::min(next_retry.value_or(now + wait), now + wait);
            sleep(std::chrono::ceil<milliseconds>(wake - now));
            wait = milliseconds(0);
            collect(Clock::now());
            if (request.positions.empty()) return {};
        }
        // Do not sit in a long wait past the moment a failed message is due.
        if (next_retry) {
            wait = std::clamp(std::chrono::ceil<milliseconds>(*next_retry - Clock::now()), milliseconds(0), wait);
        }
        ++first;

        request.topic = options.topic;
        request.max_bytes = options.max_bytes;
        request.max_wait_ms =
            static_cast<uint32_t>(std::clamp<int64_t>(wait.count(), 0, std::numeric_limits<uint32_t>::max()));
        try {
            const protocol::FetchResponse response = connection.call(request, wait);
            trouble_since.reset();
            return unpack(response);
        } catch (const ConnectionError&) {
            lost();
        }
        join();
        return {};
    }

    std::vector<Message> unpack(const protocol::FetchResponse& response) {
        std::vector<Message> messages;
        std::exception_ptr problem;
        for (const protocol::FetchedPartition& fetched : response.partitions) {
            Partition& p = find(fetched.partition);
            try {
                if (fetched.error == ErrorCode::kOffsetOutOfRange) {
                    if (p.position < fetched.start_offset) {
                        stats.skipped += fetched.start_offset - p.position;
                        p.position = fetched.start_offset;
                    } else {
                        p.position = fetched.end_offset;
                    }
                } else if (fetched.error != ErrorCode::kNone) {
                    throw Error(fetched.error, std::string(error_name(fetched.error)));
                } else {
                    take_records(p, fetched.records, messages);
                }
            } catch (const Error& e) {
                problem = std::make_exception_ptr(Error(e.code(), "partition " + std::to_string(p.id) + " at offset " +
                                                                      std::to_string(p.position) + ": " + e.what()));
            }
        }
        // Hand out what is good first. The bad partition fails again next time.
        if (problem && messages.empty()) std::rethrow_exception(problem);
        return messages;
    }

    // Like decode_records(), but good records in front of a damaged one still
    // get through instead of being held back by it.
    static void take_records(Partition& p, std::string_view bytes, std::vector<Message>& messages) {
        bool first_one = true;
        while (!bytes.empty()) {
            const RecordCheck check = check_record(bytes);
            if (check.status != RecordStatus::kOk) {
                // The broker stops at a size limit, so a cut-off message at the
                // end is normal. It always sends one whole message, though.
                if (first_one) throw Error(ErrorCode::kCorruptData, "message is damaged");
                return;
            }
            messages.push_back({p.id, decode_record(bytes.substr(0, check.size))});
            p.position = check.offset + 1;
            bytes.remove_prefix(check.size);
            first_one = false;
        }
    }

    void commit(uint32_t partition, uint64_t next) {
        while (true) {
            if (!joined) {
                if (!join()) return;  // told to stop; the message will be delivered again
                // The commit got through after all, or someone was further.
                if (find(partition).position >= next) return;
            }
            protocol::CommitRequest request;
            request.group = options.group;
            request.topic = options.topic;
            request.partition = partition;
            request.offset = next;
            try {
                connection.call(request);
                trouble_since.reset();
                Partition& p = find(partition);
                p.position = std::max(p.position, next);
                return;
            } catch (const ConnectionError&) {
                lost();
            } catch (const Error& e) {
                if (e.code() != ErrorCode::kNotOwner) throw;
                lost();
            }
        }
    }

    protocol::NackResponse nack(uint32_t partition, uint64_t offset, const std::string& reason) {
        protocol::NackRequest request;
        request.group = options.group;
        request.topic = options.topic;
        request.partition = partition;
        request.offset = offset;
        request.reason = reason;

        if (!joined && !join()) return {};
        const Partition& before = find(partition);
        const uint32_t failures = before.failing_offset == offset ? before.failures : 0;
        protocol::NackResponse response;
        while (true) {
            try {
                response = connection.call(request);
                trouble_since.reset();
                break;
            } catch (const ConnectionError&) {
                lost();
            } catch (const Error& e) {
                // Deleted meanwhile: let the next poll() find out what is left.
                if (e.code() == ErrorCode::kOffsetOutOfRange) find(partition).position = offset;
                if (e.code() != ErrorCode::kNotOwner) throw;
                lost();
            }
            if (!join()) return {};
            // Did the broker count this failure before we lost touch? Sending
            // it twice would use up two of the message's attempts.
            const Partition& p = find(partition);
            response.attempts = failures + 1;
            if (p.position > offset) {
                response.dead_lettered = true;
                response.dead_letter_topic = options.topic + ".dlq";
                break;
            }
            if (p.position == offset && p.failures > failures) break;
        }

        Partition& p = find(partition);
        ++stats.failed;
        p.failing_offset = offset;
        p.failures = response.attempts;
        if (response.dead_lettered) {
            ++stats.dead_lettered;
            p.position = offset + 1;
        } else {
            p.position = offset;
            p.paused_until = Clock::now() + milliseconds(response.retry_after_ms);
        }
        return response;
    }

    // A slow handler can still be busy with a message when retention deletes it.
    // The broker then refuses to hear about it, which is no reason to stop: the
    // next poll() moves on to the oldest message that is left.
    template <typename F>
    static void unless_deleted(F&& action) {
        try {
            action();
        } catch (const Error& e) {
            if (e.code() != ErrorCode::kOffsetOutOfRange) throw;
        }
    }

    // Runs the handler over what one poll() returned.
    void process(const std::vector<Message>& messages, const std::function<void(const Message&)>& handler) {
        const uint64_t joins_before = joins;
        for (size_t i = 0; i < messages.size();) {
            const uint32_t partition = messages[i].partition;
            size_t end = i;
            while (end < messages.size() && messages[end].partition == partition) ++end;

            const Message* done = nullptr;
            for (; i < end; ++i) {
                const Message& message = messages[i];
                if (stopping()) {
                    // Not handled, so a later run() must see it again.
                    find(partition).position = message.record.offset;
                    break;
                }
                std::optional<std::string> failure;
                try {
                    handler(message);
                } catch (const std::exception& e) {
                    failure = e.what();
                } catch (...) {
                    failure = "unknown error";
                }
                if (failure) {
                    done = nullptr;  // the nack covers everything before it too
                    unless_deleted([&] { nack(partition, message.record.offset, *failure); });
                    break;
                }
                ++stats.processed;
                done = &message;
            }
            if (done != nullptr) unless_deleted([&] { commit(partition, done->record.offset + 1); });
            i = end;
            // After joining again every partition starts from its last commit,
            // so the rest of this batch is going to come again.
            if (joins != joins_before || !joined) return;
        }
    }

    const ConsumerOptions options;
    Connection connection;
    std::vector<Partition> partitions;
    size_t first = 0;  // which partition to ask for first
    bool joined = false;
    bool has_joined = false;  // ever
    uint64_t joins = 0;
    std::optional<Clock::time_point> trouble_since;
    milliseconds pause{0};
    const std::atomic<bool>* stop = nullptr;  // set while run() is running
    ConsumerStats stats;
};

Consumer::Consumer(ConsumerOptions options) : impl_(std::make_unique<Impl>(std::move(options))) {}
Consumer::~Consumer() = default;
Consumer::Consumer(Consumer&&) noexcept = default;
Consumer& Consumer::operator=(Consumer&&) noexcept = default;

void Consumer::run(const std::function<void(const Message&)>& handler, const std::atomic<bool>& stop) {
    impl_->stop = &stop;
    try {
        while (!stop) impl_->process(impl_->poll(), handler);
    } catch (...) {
        impl_->stop = nullptr;
        // Some messages may have been fetched but not handled. Starting again
        // from the last commit makes sure that they are not skipped.
        impl_->joined = false;
        throw;
    }
    impl_->stop = nullptr;
}

std::vector<Message> Consumer::poll() {
    return impl_->poll();
}

void Consumer::commit(const Message& message) {
    impl_->commit(message.partition, message.record.offset + 1);
}

protocol::NackResponse Consumer::nack(const Message& message, const std::string& reason) {
    return impl_->nack(message.partition, message.record.offset, reason);
}

const ConsumerStats& Consumer::stats() const {
    return impl_->stats;
}

std::vector<uint32_t> Consumer::partitions() const {
    std::vector<uint32_t> ids;
    for (const Impl::Partition& p : impl_->partitions) ids.push_back(p.id);
    return ids;
}

}  // namespace mk::client
