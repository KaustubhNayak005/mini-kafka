// The promise that matters most: once the broker has confirmed a message, a
// crash cannot lose it. These tests start the real server program, kill it with
// SIGKILL (kill -9) at random moments while it is busy, start it again on the
// same files and check every confirmed message.
//
// What this does not prove: SIGKILL ends the program but not Linux, which still
// writes out what it holds in memory. Losing power is a harder test, and the
// reason why --fsync always exists.

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <map>
#include <mutex>
#include <random>
#include <set>

#include "client/client.h"
#include "client/consumer.h"
#include "client/producer.h"
#include "common/file.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;
using namespace std::chrono_literals;

namespace {

// Seed and number of kills can be changed to run longer or to repeat a failure:
//   MK_CRASH_SEED=7 MK_CRASH_ROUNDS=500 ./crash_test
unsigned setting(const char* name, unsigned fallback) {
    const char* text = std::getenv(name);
    return text == nullptr ? fallback : static_cast<unsigned>(std::stoul(text));
}

// The real minikafka-server in its own process.
class ServerProcess {
public:
    ServerProcess(const std::filesystem::path& data, const std::string& fsync) {
        int ends[2];
        if (::pipe2(ends, O_CLOEXEC) != 0) throw_errno("pipe");
        const UniqueFd output(ends[0]);
        UniqueFd input(ends[1]);
        // Small segments, so that kills also land while a new one is started.
        const std::vector<std::string> words{
            MK_SERVER_PATH, "--data-dir",          data.string(), "--port",          "0",    "--fsync",
            fsync,          "--fsync-interval-ms", "20",          "--segment-bytes", "20000"};
        std::vector<char*> arguments;
        for (const std::string& word : words) arguments.push_back(const_cast<char*>(word.c_str()));
        arguments.push_back(nullptr);

        pid_ = ::fork();
        if (pid_ < 0) throw_errno("fork");
        if (pid_ == 0) {
            ::dup2(input.get(), STDOUT_FILENO);
            ::execv(MK_SERVER_PATH, arguments.data());
            ::_exit(127);
        }
        input.reset();

        // It prints "listening on 127.0.0.1:PORT" when it is ready.
        std::string line;
        for (char c = 0; ::read(output.get(), &c, 1) == 1 && c != '\n';) line += c;
        const size_t colon = line.rfind(':');
        if (!line.starts_with("listening on ") || colon == std::string::npos) {
            kill();
            throw std::runtime_error("server did not start: '" + line + "'");
        }
        port_ = static_cast<uint16_t>(std::stoul(line.substr(colon + 1)));
    }
    ~ServerProcess() { kill(); }
    ServerProcess(const ServerProcess&) = delete;
    ServerProcess& operator=(const ServerProcess&) = delete;

    void kill() { end(SIGKILL); }
    int stop() { return end(SIGTERM); }

    client::ClientOptions client_options() const {
        client::ClientOptions options;
        options.port = port_;
        options.request_timeout = 20s;
        return options;
    }

private:
    int end(int signal) {
        if (pid_ <= 0) return -1;
        ::kill(pid_, signal);
        int status = 0;
        ::waitpid(pid_, &status, 0);
        pid_ = -1;
        return status;
    }

    pid_t pid_ = -1;
    uint16_t port_ = 0;
};

constexpr uint32_t kPartitions = 3;

std::vector<Record> read_partition(client::Client& client, const std::string& topic, uint32_t partition) {
    std::vector<Record> all;
    const uint64_t end = client.list_offsets(topic, partition).end_offset;
    while (all.size() < end) {
        protocol::FetchRequest request;
        request.topic = topic;
        request.max_bytes = 1 << 20;
        request.positions = {{partition, all.size()}};
        const auto part = decode_records(client.fetch(request).partitions.at(0).records);
        if (part.empty()) throw std::runtime_error("fetch made no progress");
        for (const Record& record : part) {
            if (record.offset != all.size()) throw std::runtime_error("offsets are not in sequence");
            all.push_back(record);
        }
    }
    return all;
}

}  // namespace

class CrashTest : public testing::TestWithParam<std::string> {};

TEST_P(CrashTest, ConfirmedMessagesSurviveKillNine) {
    const TempDir data;
    const unsigned seed = setting("MK_CRASH_SEED", std::random_device{}());
    const unsigned rounds = setting("MK_CRASH_ROUNDS", 25);
    SCOPED_TRACE("MK_CRASH_SEED=" + std::to_string(seed));
    std::mt19937 random(seed);

    // Where each confirmed message was saved, by partition.
    std::vector<std::map<uint64_t, std::string>> confirmed(kPartitions);
    size_t unconfirmed_kept = 0;
    {
        ServerProcess server(data.path(), GetParam());
        client::Client(server.client_options()).create_topic("t", {kPartitions, 5, 1});
    }

    for (unsigned round = 0; round < rounds; ++round) {
        ServerProcess server(data.path(), GetParam());
        std::vector<std::thread> producers;
        for (uint32_t partition = 0; partition < kPartitions; ++partition) {
            producers.emplace_back([&, partition, batch_seed = random()] {
                std::mt19937 local(batch_seed);
                client::Client client(server.client_options());
                try {
                    for (int i = 0;; ++i) {
                        std::vector<Record> batch;
                        const size_t size = 1 + local() % 20;
                        for (size_t k = 0; k < size; ++k) {
                            batch.push_back(make_record(std::to_string(round) + "/" + std::to_string(partition) + "/" +
                                                        std::to_string(i) + "/" + std::to_string(k) +
                                                        std::string(local() % 300, '.')));
                        }
                        const uint64_t base = client.produce("t", partition, batch);
                        // Only now is it a promise.
                        for (size_t k = 0; k < size; ++k) confirmed[partition][base + k] = batch[k].value;
                    }
                } catch (const client::ConnectionError&) {
                    // The kill. The last batch may or may not have been saved.
                }
            });
        }
        std::this_thread::sleep_for(std::chrono::microseconds(1000 + random() % 60'000));
        server.kill();
        for (std::thread& producer : producers) producer.join();

        ServerProcess restarted(data.path(), GetParam());
        client::Client client(restarted.client_options());
        unconfirmed_kept = 0;
        for (uint32_t partition = 0; partition < kPartitions; ++partition) {
            const std::vector<Record> saved = read_partition(client, "t", partition);
            for (const auto& [offset, value] : confirmed[partition]) {
                ASSERT_LT(offset, saved.size()) << "round " << round << ": lost partition " << partition;
                ASSERT_EQ(saved[offset].value, value) << "round " << round << ": changed partition " << partition;
            }
            unconfirmed_kept += saved.size() - confirmed[partition].size();
        }
        ASSERT_EQ(WEXITSTATUS(restarted.stop()), 0);
    }

    size_t total = 0;
    for (const auto& partition : confirmed) total += partition.size();
    std::cout << "[ crash    ] fsync " << GetParam() << ": " << rounds << " kills, " << total
              << " confirmed messages, 0 lost, " << unconfirmed_kept << " saved without the producer hearing back\n";
    EXPECT_GT(total, rounds);
}

INSTANTIATE_TEST_SUITE_P(EveryFsyncMode, CrashTest, testing::Values("always", "interval", "never"),
                         [](const auto& mode) { return mode.param; });

// Consumers get everything at least once, whatever is killed when. The group's
// position must never be ahead of the work that was really done.
TEST(CrashGroupTest, NothingIsSkippedAndBadMessagesReachTheDeadLetterTopic) {
    const TempDir data;
    const unsigned seed = setting("MK_CRASH_SEED", std::random_device{}());
    SCOPED_TRACE("MK_CRASH_SEED=" + std::to_string(seed));
    std::mt19937 random(seed);
    constexpr int kMessages = 3000;
    const auto is_bad = [](int number) { return number % 50 == 7; };

    {
        ServerProcess server(data.path(), "always");
        client::Client(server.client_options()).create_topic("t", {kPartitions, 3, 1});
        client::ProducerOptions options;
        options.client = server.client_options();
        options.batch_records = 50;
        client::Producer producer("t", options);
        for (int i = 0; i < kMessages; ++i) producer.send(std::to_string(i));
        producer.flush();
    }

    std::set<int> handled;
    int kills = 0;
    int deliveries = 0;
    for (bool finished = false; !finished;) {
        ASSERT_LT(kills, 200) << "no progress";
        ServerProcess server(data.path(), "always");
        client::ConsumerOptions options;
        options.client = server.client_options();
        options.group = "g";
        options.topic = "t";
        options.max_wait = 50ms;
        options.max_bytes = 500;       // a dozen messages, so that there are many commits to interrupt
        options.rejoin_timeout = 0ms;  // the broker is gone for good; do not wait for it

        // Short lives at first; a little longer each time, so that a slow
        // machine gets through as well.
        const auto life = std::chrono::milliseconds(3 + random() % 20 + static_cast<unsigned>(kills));
        std::atomic<bool> stop{false};
        std::thread killer([&] {
            std::this_thread::sleep_for(life);
            server.kill();
            stop = true;
        });
        try {
            client::Consumer consumer(options);
            consumer.run(
                [&](const client::Message& message) {
                    ++deliveries;
                    const int number = std::stoi(message.record.value);
                    if (is_bad(number)) throw std::runtime_error("bad message");
                    handled.insert(number);
                },
                stop);
        } catch (const client::ConnectionError&) {
            // the kill
        }
        killer.join();
        ++kills;

        ServerProcess check(data.path(), "always");
        client::Client client(check.client_options());
        finished = true;
        for (const auto& p : client.describe_group("g", "t").partitions) finished = finished && p.lag() == 0;
    }

    EXPECT_GT(kills, 3) << "too few kills to prove anything";
    for (int i = 0; i < kMessages; ++i) EXPECT_EQ(handled.contains(i), !is_bad(i)) << "message " << i;

    // Every bad message is in the dead-letter topic, perhaps more than once.
    ServerProcess server(data.path(), "always");
    client::Client client(server.client_options());
    std::set<int> dead;
    size_t dead_records = 0;
    for (uint32_t partition = 0; partition < kPartitions; ++partition) {
        for (const Record& record : read_partition(client, "t.dlq", partition)) {
            dead.insert(std::stoi(record.value));
            ++dead_records;
        }
    }
    for (int i = 0; i < kMessages; ++i) EXPECT_EQ(dead.contains(i), is_bad(i)) << "message " << i;
    std::cout << "[ crash    ] group: " << kills << " kills, " << deliveries << " deliveries of " << kMessages
              << " messages, " << dead.size() << " bad ones dead-lettered (" << dead_records << " copies)\n";
}
