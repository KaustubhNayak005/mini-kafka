// The promise of --wait-for-followers 1: once a message is confirmed, losing
// either server loses nothing, and not even the complete loss of the leader's
// disk does. And no consumer has ever seen a message that is later gone.
//
// Two real servers run while producers write and a consumer reads. Again and
// again one or both are killed with kill -9 at random moments and started
// again. Every few rounds the leader is killed for good: its folder is deleted,
// the follower takes over, and an empty new follower copies everything. Often
// the follower is frozen just before that, so that the leader takes messages to
// the grave that nobody else has. Nobody may have been promised those.

#include <atomic>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <thread>

#include "server_process.h"

using namespace mk;
using namespace mk::test;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

constexpr uint32_t kPartitions = 3;

// What must never be lost, by partition and offset.
class Promises {
public:
    void add(uint32_t partition, uint64_t offset, const std::string& value) {
        std::lock_guard lock(mutex_);
        const auto [it, added] = values_[partition].emplace(offset, value);
        EXPECT_EQ(it->second, value) << "offset " << offset << " of partition " << partition << " was used twice";
    }
    std::map<uint64_t, std::string> of(uint32_t partition) const {
        std::lock_guard lock(mutex_);
        return values_[partition];
    }
    size_t size() const {
        std::lock_guard lock(mutex_);
        size_t total = 0;
        for (const auto& partition : values_) total += partition.size();
        return total;
    }

private:
    mutable std::mutex mutex_;
    std::vector<std::map<uint64_t, std::string>> values_ = std::vector<std::map<uint64_t, std::string>>(kPartitions);
};

class Pair {
public:
    explicit Pair(std::string fsync) : fsync_(std::move(fsync)) {}

    void start_leader() {
        leader_ = std::make_unique<ServerProcess>(
            folder(), fsync_, std::vector<std::string>{"--wait-for-followers", "1", "--follower-timeout-ms", "20000"},
            port_);
        port_ = leader_->port();  // clients and the follower look for it here
    }
    void start_follower() {
        follower_ = std::make_unique<ServerProcess>(
            folder(1), fsync_, std::vector<std::string>{"--follow", "127.0.0.1:" + std::to_string(port_)});
    }
    void kill_leader() { leader_.reset(); }
    void kill_follower() { follower_.reset(); }
    void freeze_follower() { follower_->freeze(); }

    // The leader's disk is gone. Its follower takes over, and gets a new one.
    void lose_leader() {
        kill_leader();
        kill_follower();
        fs::remove_all(folder());
        ++generation_;
        start_leader();
        start_follower();
    }

    client::ClientOptions client_options() const { return leader_->client_options(); }

private:
    fs::path folder(int ahead = 0) const { return dir_.path() / std::to_string(generation_ + ahead); }

    TempDir dir_;
    const std::string fsync_;
    int generation_ = 0;
    uint16_t port_ = 0;
    std::unique_ptr<ServerProcess> leader_;
    std::unique_ptr<ServerProcess> follower_;
};

// Repeats `action` for as long as the servers are not ready for it.
template <typename Action>
void until_it_works(Action&& action) {
    const auto deadline = std::chrono::steady_clock::now() + 30s;
    while (true) {
        try {
            return action();
        } catch (const client::ConnectionError&) {
            if (std::chrono::steady_clock::now() > deadline) throw;
        } catch (const Error&) {
            if (std::chrono::steady_clock::now() > deadline) throw;
        }
        std::this_thread::sleep_for(5ms);
    }
}

}  // namespace

class ReplicationCrash : public testing::TestWithParam<std::string> {};

TEST_P(ReplicationCrash, ConfirmedMessagesSurviveTheLossOfEitherServer) {
    const unsigned seed = setting("MK_CRASH_SEED", std::random_device{}());
    const unsigned rounds = setting("MK_CRASH_ROUNDS", 16);
    SCOPED_TRACE("MK_CRASH_SEED=" + std::to_string(seed));
    std::mt19937 random(seed);

    Pair servers(GetParam());
    servers.start_leader();
    servers.start_follower();
    client::Client(servers.client_options()).create_topic("t", {kPartitions, 5, 1});
    const client::ClientOptions address = servers.client_options();

    Promises confirmed;
    Promises seen;
    std::atomic<bool> stop{false};
    std::vector<std::thread> clients;
    for (uint32_t partition = 0; partition < kPartitions; ++partition) {
        clients.emplace_back([&, partition, own_seed = random()] {
            std::mt19937 local(own_seed);
            client::Client client(address);
            for (int i = 0; !stop; ++i) {
                std::vector<Record> batch(1 + local() % 20);
                for (size_t k = 0; k < batch.size(); ++k) {
                    batch[k].value = std::to_string(partition) + "/" + std::to_string(i) + "/" + std::to_string(k) +
                                     std::string(local() % 300, '.');
                }
                try {
                    const uint64_t base = client.produce("t", partition, batch);
                    for (size_t k = 0; k < batch.size(); ++k) confirmed.add(partition, base + k, batch[k].value);
                } catch (const client::ConnectionError&) {
                    std::this_thread::sleep_for(2ms);  // killed; this batch is no promise
                } catch (const Error& e) {
                    EXPECT_EQ(e.code(), ErrorCode::kTooFewFollowers) << e.what();
                    std::this_thread::sleep_for(2ms);
                }
            }
        });
    }
    clients.emplace_back([&] {
        client::Client client(address);
        protocol::FetchRequest request;
        request.topic = "t";
        request.max_bytes = 100'000;
        request.max_wait_ms = 50;
        for (uint32_t p = 0; p < kPartitions; ++p) request.positions.push_back({p, 0});
        while (!stop) {
            try {
                for (const auto& part : client.fetch(request).partitions) {
                    ASSERT_EQ(part.error, ErrorCode::kNone) << error_name(part.error) << ": a consumer was too far";
                    for (const Record& record : decode_records(part.records)) {
                        ASSERT_EQ(record.offset, request.positions[part.partition].offset);
                        seen.add(part.partition, record.offset, record.value);
                        ++request.positions[part.partition].offset;
                    }
                }
            } catch (const client::ConnectionError&) {
                std::this_thread::sleep_for(2ms);
            }
        }
    });

    // Once a new message is confirmed, the follower has everything before it.
    const auto wait_for_follower = [&] {
        client::Client client(address);
        for (uint32_t p = 0; p < kPartitions; ++p) {
            until_it_works([&] {
                const Record record = make_record("marker");
                confirmed.add(p, client.produce("t", p, {record}), record.value);
            });
        }
    };

    unsigned kills = 0;
    unsigned takeovers = 0;
    try {
        for (unsigned round = 0; round < rounds; ++round) {
            std::this_thread::sleep_for(std::chrono::microseconds(1000 + random() % 100'000));
            switch (random() % 4) {
                case 0:
                    servers.kill_leader();
                    servers.start_leader();
                    ++kills;
                    break;
                case 1:
                    servers.kill_follower();
                    servers.start_follower();
                    ++kills;
                    break;
                case 2:
                    servers.kill_leader();
                    servers.kill_follower();
                    servers.start_follower();
                    servers.start_leader();
                    kills += 2;
                    break;
                default:
                    // Two copies are needed before one can be lost.
                    wait_for_follower();
                    std::this_thread::sleep_for(std::chrono::microseconds(random() % 30'000));
                    if (random() % 3 != 0) {
                        servers.freeze_follower();
                        std::this_thread::sleep_for(std::chrono::microseconds(random() % 20'000));
                        if (random() % 2 == 0) {
                            servers.kill_leader();
                            servers.start_leader();
                            std::this_thread::sleep_for(20ms);
                        }
                    }
                    servers.lose_leader();
                    ++takeovers;
                    kills += 2;
                    break;
            }
        }
        wait_for_follower();
        std::this_thread::sleep_for(20ms);
        servers.lose_leader();
        ++takeovers;
    } catch (const std::exception& e) {
        ADD_FAILURE() << e.what();
    }
    stop = true;
    for (std::thread& client : clients) client.join();
    if (HasFailure()) return;

    wait_for_follower();
    client::Client client(address);
    for (uint32_t partition = 0; partition < kPartitions; ++partition) {
        const std::vector<Record> saved = read_partition(client, "t", partition);
        for (const Promises* promises : {&confirmed, &seen}) {
            for (const auto& [offset, value] : promises->of(partition)) {
                ASSERT_LT(offset, saved.size()) << "lost from partition " << partition;
                ASSERT_EQ(saved[offset].value, value) << "changed: " << partition << "/" << offset;
            }
        }
    }
    std::cout << "[ crash    ] fsync " << GetParam() << ": " << kills << " kills, " << takeovers << " lost disks, 0 of "
              << confirmed.size() << " confirmed and " << seen.size() << " consumed messages lost\n";
    EXPECT_GT(confirmed.size(), rounds);
}

INSTANTIATE_TEST_SUITE_P(EveryFsyncMode, ReplicationCrash, testing::Values("always", "interval", "never"),
                         [](const auto& mode) { return mode.param; });

// A follower that is killed while it deletes its old messages and starts over.
TEST(ReplicationCrashBehind, StartingOverSurvivesKills) {
    const unsigned seed = setting("MK_CRASH_SEED", std::random_device{}());
    SCOPED_TRACE("MK_CRASH_SEED=" + std::to_string(seed));
    std::mt19937 random(seed);
    const TempDir leader_data;
    const TempDir data;
    const ServerProcess leader(leader_data.path(), "never",
                               {"--retention-bytes", "60000", "--retention-check-ms", "5"});
    const std::vector<std::string> follow{"--follow", "127.0.0.1:" + std::to_string(leader.port())};
    client::Client client(leader.client_options());
    client.create_topic("t");

    uint64_t next = 0;
    const auto produce = [&](int batches) {
        for (int i = 0; i < batches; ++i) {
            std::vector<Record> batch(20);
            for (Record& record : batch) record.value = std::to_string(next++) + std::string(200, '.');
            client.produce("t", 0, batch);
        }
    };
    const auto offsets = [&](const ServerProcess& follower) {
        protocol::ListOffsetsResponse response;
        until_it_works([&] { response = client::Client(follower.client_options()).list_offsets("t", 0); });
        return response;
    };
    int started_over = 0;
    for (int round = 0; round < 12; ++round) {
        uint64_t start = 0;
        {
            const ServerProcess follower(data.path(), "never", follow);
            ASSERT_TRUE(eventually([&] { return offsets(follower).end_offset == next; })) << "round " << round;
            start = offsets(follower).start_offset;
        }
        produce(40);  // more than the leader keeps
        ASSERT_TRUE(eventually([&] { return client.list_offsets("t", 0).start_offset > next - 400; }));
        for (int kill = 0; kill < 3; ++kill) {
            const ServerProcess follower(data.path(), "never", follow);
            std::this_thread::sleep_for(std::chrono::microseconds(random() % 15'000));
        }
        const ServerProcess follower(data.path(), "never", follow);
        ASSERT_TRUE(eventually([&] { return offsets(follower).end_offset == next; })) << "round " << round;
        if (offsets(follower).start_offset > start) ++started_over;
    }
    EXPECT_EQ(started_over, 12);

    // Nothing but the right messages, without a hole.
    const ServerProcess promoted(data.path(), "never");
    client::Client reader(promoted.client_options());
    uint64_t offset = reader.list_offsets("t", 0).start_offset;
    while (offset < next) {
        protocol::FetchRequest request;
        request.topic = "t";
        request.max_bytes = 1 << 20;
        request.positions = {{0, offset}};
        const auto records = decode_records(reader.fetch(request).partitions.at(0).records);
        ASSERT_FALSE(records.empty());
        for (const Record& record : records) {
            ASSERT_EQ(record.offset, offset);
            ASSERT_EQ(record.value, std::to_string(offset) + std::string(200, '.'));
            ++offset;
        }
    }
}
