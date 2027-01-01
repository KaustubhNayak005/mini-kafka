// A leader and its followers, as real brokers inside the test program. Where
// the exact order of events matters, the test plays the follower itself.

#include <future>
#include <map>
#include <optional>

#include "broker/follower.h"
#include "client/consumer.h"
#include "client/producer.h"
#include "test_broker.h"

using namespace mk;
using namespace mk::test;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

struct Stored {
    uint64_t start = 0;
    std::vector<Record> records;
    bool operator==(const Stored&) const = default;
};

// Looks into the files of a broker that is not running.
Stored stored(const fs::path& data, const std::string& topic, uint32_t partition) {
    const fs::path dir = data / "topics" / topic / std::to_string(partition);
    if (!fs::exists(dir)) throw std::runtime_error(dir.string() + " does not exist");
    const Log log(dir, {});
    Stored all{log.start_offset(), {}};
    for (uint64_t offset = all.start; offset < log.end_offset(); ++offset) all.records.push_back(log.read_one(offset));
    return all;
}

std::vector<std::string> values(const Stored& stored) {
    std::vector<std::string> values;
    for (const Record& record : stored.records) values.push_back(record.value);
    return values;
}

class Replication : public testing::Test {
protected:
    Replication() {
        leader_options_ = options_for("leader");
        follower_options_ = options_for("follower");
    }

    BrokerOptions options_for(const std::string& name) const {
        BrokerOptions options = TestBroker::options_for(folder(name));
        options.log.segment_bytes = 2000;
        options.log.fsync = FsyncMode::kNever;  // speed; the crash test uses the others
        options.follower_timeout = 10s;
        return options;
    }

    fs::path folder(const std::string& name) const { return dir_.path() / name; }

    void start_leader() {
        leader_.reset();
        leader_ = std::make_unique<TestBroker>(leader_options_, leader_port_);
        leader_port_ = leader_->port();  // the same again after a restart
    }

    std::unique_ptr<TestBroker> new_follower(BrokerOptions options) const {
        options.follow = LeaderAddress{"127.0.0.1", leader_port_};
        return std::make_unique<TestBroker>(options);
    }
    void start_follower() {
        follower_.reset();
        follower_ = new_follower(follower_options_);
    }

    void produce(const std::string& topic, uint32_t partition, int from, int to) {
        client::Client client = leader_->client();
        for (int i = from; i < to; ++i) client.produce(topic, partition, {make_record("value-" + std::to_string(i))});
    }

    static uint64_t end_of(const TestBroker& broker, const std::string& topic, uint32_t partition = 0) {
        try {
            return broker.client().list_offsets(topic, partition).end_offset;
        } catch (const Error&) {
            return 0;  // it does not have the topic yet
        }
    }

    // Everybody asks for the same topic here.
    bool follower_reaches(uint64_t end, uint32_t partition = 0) const {
        return eventually([&] { return end_of(*follower_, "t", partition) == end; });
    }

    static protocol::FetchRequest fetch(uint64_t offset, uint64_t follower = 0, uint32_t checksum = 0) {
        protocol::FetchRequest request;
        request.topic = "t";
        request.max_bytes = 1 << 20;
        request.positions = {{0, offset, checksum}};
        request.follower = follower;
        return request;
    }

    // What a consumer can see from `offset` on.
    size_t visible(uint64_t offset = 0) const {
        const auto response = leader_->client().fetch(fetch(offset));
        EXPECT_EQ(response.partitions.at(0).error, ErrorCode::kNone);
        return decode_records(response.partitions.at(0).records).size();
    }

    TempDir dir_;
    BrokerOptions leader_options_;
    BrokerOptions follower_options_;
    uint16_t leader_port_ = 0;
    std::unique_ptr<TestBroker> leader_;
    std::unique_ptr<TestBroker> follower_;
};

// The test itself as a follower, to decide what is reported when.
class FakeFollower {
public:
    FakeFollower(const TestBroker& leader, uint64_t number) : client_(leader.client()), number_(number) {
        client_.list_topics(number);
    }

    protocol::FetchedPartition fetch(uint64_t offset, uint32_t checksum) {
        protocol::FetchRequest request;
        request.topic = "t";
        request.max_bytes = 1 << 20;
        request.positions = {{0, offset, checksum}};
        request.follower = number_;
        return client_.fetch(request).partitions.at(0);
    }

    // Takes everything there is. report() then says so.
    void save() {
        const protocol::FetchedPartition fetched = fetch(next_, checksum_);
        ASSERT_EQ(fetched.error, ErrorCode::kNone);
        std::string_view rest = fetched.records;
        while (!rest.empty()) {
            const RecordCheck check = check_record(rest);
            ASSERT_EQ(check.status, RecordStatus::kOk);
            checksum_ = load_le<uint32_t>(rest.data() + 4);
            next_ = check.offset + 1;
            rest.remove_prefix(check.size);
        }
    }
    void report() { ASSERT_EQ(fetch(next_, checksum_).error, ErrorCode::kNone); }

    uint64_t next() const { return next_; }
    uint32_t checksum() const { return checksum_; }

private:
    client::Client client_;
    uint64_t number_;
    uint64_t next_ = 0;
    uint32_t checksum_ = 0;
};

}  // namespace

TEST_F(Replication, TheCopyIsTheSame) {
    start_leader();
    client::Client client = leader_->client();
    client.create_topic("t", {3, 7, 123});
    for (int i = 0; i < 300; ++i) {
        Record record = make_record("value-" + std::to_string(i), i % 2 ? "key" : "");
        if (i % 3 == 0) record.headers = {{"number", std::to_string(i)}, {"empty", ""}};
        client.produce("t", static_cast<uint32_t>(i) % 3, {record});
    }
    client.produce("t", 1, {make_record(std::string(900'000, 'x')), make_record("")});

    start_follower();
    ASSERT_TRUE(follower_reaches(100));
    ASSERT_TRUE(follower_reaches(102, 1));
    ASSERT_TRUE(follower_reaches(100, 2));

    // Topics and messages that come later are copied as well.
    client.create_topic("later", {1, 0, 5});
    std::vector<Record> batch;
    for (int i = 0; i < 1000; ++i) batch.push_back(make_record(std::to_string(i)));
    client.produce("later", 0, batch);
    client.produce("t", 2, {make_record("late")});
    ASSERT_TRUE(eventually([&] { return end_of(*follower_, "later") == 1000; }));
    ASSERT_TRUE(follower_reaches(101, 2));
    EXPECT_EQ(follower_->client().describe_topic("t").config, client.describe_topic("t").config);
    EXPECT_EQ(follower_->client().describe_topic("later").config, client.describe_topic("later").config);

    leader_.reset();
    follower_.reset();
    for (uint32_t p = 0; p < 3; ++p) {
        EXPECT_EQ(stored(folder("follower"), "t", p), stored(folder("leader"), "t", p)) << p;
    }
    EXPECT_EQ(stored(folder("follower"), "later", 0), stored(folder("leader"), "later", 0));
}

TEST_F(Replication, AFollowerServesNoClients) {
    start_leader();
    leader_->client().create_topic("t");
    produce("t", 0, 0, 5);
    start_follower();
    ASSERT_TRUE(follower_reaches(5));

    client::Client client = follower_->client();
    client.ping();
    EXPECT_EQ(client.list_topics().size(), 1u);
    EXPECT_EQ(client.describe_topic("t").config.partitions, 1u);

    const std::string leader = "127.0.0.1:" + std::to_string(leader_port_);
    const auto expect_refused = [&](auto action) {
        try {
            action();
            ADD_FAILURE() << "not refused";
        } catch (const Error& e) {
            EXPECT_EQ(e.code(), ErrorCode::kNotLeader);
            EXPECT_THAT(e.what(), testing::HasSubstr(leader));
        }
    };
    expect_refused([&] { client.create_topic("new"); });
    expect_refused([&] { client.produce("t", 0, {make_record("x")}); });
    expect_refused([&] { client.fetch(fetch(0)); });
    expect_refused([&] { client.join_group({"g", "t", 0, 1}); });
    expect_refused([&] { client.describe_group("g", "t"); });
    protocol::CommitRequest commit;
    commit.group = "g";
    commit.topic = "t";
    expect_refused([&] { client.commit(commit); });
    EXPECT_EQ(end_of(*follower_, "t"), 5u);
}

TEST_F(Replication, GoesOnAfterRestartsOfEitherSide) {
    start_leader();
    leader_->client().create_topic("t");
    start_follower();
    for (int round = 0; round < 6; ++round) {
        if (round % 2 == 0) {
            start_leader();
        } else {
            start_follower();
        }
        produce("t", 0, round * 20, (round + 1) * 20);
        ASSERT_TRUE(follower_reaches(static_cast<uint64_t>(round + 1) * 20)) << "round " << round;
    }
    leader_.reset();
    follower_.reset();
    EXPECT_EQ(stored(folder("follower"), "t", 0), stored(folder("leader"), "t", 0));
}

TEST_F(Replication, MessagesCountOnlyOnceAFollowerHasThem) {
    leader_options_.wait_for_followers = 1;
    start_leader();
    leader_->client().create_topic("t");

    EXPECT_EQ(error_of([&] { produce("t", 0, 0, 1); }), ErrorCode::kTooFewFollowers);
    EXPECT_EQ(leader_->client().describe_group("g", "t").partitions.at(0).end_offset, 0u) << "nothing was saved";

    FakeFollower follower(*leader_, 77);
    auto produced = std::async(std::launch::async, [&] {
        return leader_->client().produce("t", 0, {make_record("a"), make_record("b"), make_record("c")});
    });
    protocol::FetchRequest request = fetch(0);
    request.max_wait_ms = 5'000;
    auto consumed = std::async(std::launch::async, [&] { return leader_->client().fetch(request).partitions.at(0); });

    ASSERT_TRUE(eventually([&] {
        follower.save();
        return follower.next() == 3;
    }));
    // The follower has asked for them, but nobody knows whether it saved them.
    EXPECT_EQ(produced.wait_for(50ms), std::future_status::timeout);
    EXPECT_EQ(consumed.wait_for(0ms), std::future_status::timeout);
    EXPECT_EQ(visible(), 0u);
    EXPECT_EQ(end_of(*leader_, "t"), 0u);

    const auto reported = std::chrono::steady_clock::now();
    follower.report();
    EXPECT_EQ(produced.get(), 0u);
    const protocol::FetchedPartition seen = consumed.get();
    EXPECT_LT(std::chrono::steady_clock::now() - reported, 2s) << "both are told at once";
    EXPECT_EQ(decode_records(seen.records).size(), 3u);
    EXPECT_EQ(seen.end_offset, 3u);
    EXPECT_EQ(end_of(*leader_, "t"), 3u);
}

TEST_F(Replication, AConsumerGetsTheConfirmedPartOfABatch) {
    leader_options_.wait_for_followers = 1;
    leader_options_.follower_timeout = 50ms;
    start_leader();
    leader_->client().create_topic("t");
    FakeFollower follower(*leader_, 77);
    EXPECT_EQ(error_of([&] { produce("t", 0, 0, 1); }), ErrorCode::kNotConfirmed);
    EXPECT_EQ(error_of([&] { produce("t", 0, 1, 2); }), ErrorCode::kNotConfirmed) << "saved, and nobody has them";
    EXPECT_EQ(visible(), 0u);

    const auto first = follower.fetch(0, 0);
    const uint32_t checksum = load_le<uint32_t>(first.records.data() + 4);
    EXPECT_EQ(follower.fetch(1, checksum).error, ErrorCode::kNone);
    EXPECT_EQ(visible(), 1u);
    EXPECT_EQ(visible(1), 0u) << "asking further on is no error";
    EXPECT_EQ(visible(2), 0u);
    follower.save();
    follower.report();
    EXPECT_EQ(visible(), 2u) << "confirmed in the end, although the producer gave up";
}

TEST_F(Replication, WrongReportsConfirmNothing) {
    leader_options_.wait_for_followers = 1;
    leader_options_.follower_timeout = 50ms;
    start_leader();
    leader_->client().create_topic("t");
    FakeFollower follower(*leader_, 77);
    EXPECT_EQ(error_of([&] { produce("t", 0, 0, 1); }), ErrorCode::kNotConfirmed);
    follower.save();

    EXPECT_EQ(follower.fetch(1, follower.checksum() ^ 1).error, ErrorCode::kLogsDiffer);
    const protocol::FetchedPartition beyond = follower.fetch(2, follower.checksum());
    EXPECT_EQ(beyond.error, ErrorCode::kOffsetOutOfRange);
    EXPECT_EQ(beyond.end_offset, 1u) << "the real end";
    EXPECT_EQ(visible(), 0u);
    follower.report();
    EXPECT_EQ(visible(), 1u);
}

TEST_F(Replication, TwoFollowersAreNotTheSameOneTwice) {
    leader_options_.wait_for_followers = 2;
    leader_options_.follower_timeout = 50ms;
    start_leader();
    leader_->client().create_topic("t");
    FakeFollower one(*leader_, 1);
    FakeFollower same(*leader_, 1);  // as after a reconnect
    EXPECT_EQ(error_of([&] { produce("t", 0, 0, 1); }), ErrorCode::kTooFewFollowers);
    FakeFollower two(*leader_, 2);
    EXPECT_EQ(error_of([&] { produce("t", 0, 0, 1); }), ErrorCode::kNotConfirmed);
    for (FakeFollower* f : {&one, &same}) {
        f->save();
        f->report();
    }
    EXPECT_EQ(visible(), 0u);
    two.save();
    two.report();
    EXPECT_EQ(visible(), 1u);
}

TEST_F(Replication, ProducersAreRefusedOnceTheFollowerLeaves) {
    leader_options_.wait_for_followers = 1;
    start_leader();
    leader_->client().create_topic("t");
    start_follower();
    ASSERT_TRUE(follower_reaches(0));
    ASSERT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 0, 1); }) == ErrorCode::kNone; }));
    follower_.reset();
    EXPECT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 1, 2); }) == ErrorCode::kTooFewFollowers; }));
    EXPECT_GE(visible(), 1u) << "what is confirmed can still be read";
}

// The broker has four worker threads here. If a waiting producer held on to
// one, the follower's requests would never be handled.
TEST_F(Replication, ManyWaitingProducersDoNotHoldUpTheFollower) {
    leader_options_.wait_for_followers = 2;
    start_leader();
    leader_->client().create_topic("t", {4, 5, 1});
    start_follower();
    const auto second = new_follower(options_for("second"));
    std::vector<std::thread> producers;
    std::atomic<int> confirmed{0};
    ASSERT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 0, 1); }) == ErrorCode::kNone; }));
    for (uint32_t i = 0; i < 40; ++i) {
        producers.emplace_back([&, i] {
            client::Client client = leader_->client();
            for (int k = 0; k < 10; ++k) {
                client.produce("t", i % 4, {make_record(std::to_string(k))});
                ++confirmed;
            }
        });
    }
    for (std::thread& t : producers) t.join();
    EXPECT_EQ(confirmed, 400);
    for (uint32_t p = 0; p < 4; ++p) {
        EXPECT_EQ(end_of(*follower_, "t", p), end_of(*leader_, "t", p)) << "both have it before the producer knows";
        EXPECT_EQ(end_of(*second, "t", p), end_of(*leader_, "t", p));
    }
}

// The leader does not remember what was confirmed. Until a follower has
// reported again, consumers wait, and keep their places.
TEST_F(Replication, AfterALeaderRestartConsumersWaitForAFollower) {
    leader_options_.wait_for_followers = 1;
    start_leader();
    leader_->client().create_topic("t");
    start_follower();
    ASSERT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 0, 1); }) == ErrorCode::kNone; }));
    produce("t", 0, 1, 10);

    client::ConsumerOptions options;
    options.client = leader_->client_options();
    options.group = "g";
    options.topic = "t";
    options.max_wait = 100ms;
    {
        client::Consumer consumer(options);
        const auto messages = consumer.poll();
        ASSERT_EQ(messages.size(), 10u);
        consumer.commit(messages[5]);
    }
    follower_.reset();
    start_leader();
    client::Consumer consumer(options);
    EXPECT_TRUE(consumer.poll().empty());
    EXPECT_EQ(leader_->client().describe_group("g", "t").partitions.at(0).committed, 6u);
    start_follower();
    std::vector<client::Message> messages;
    ASSERT_TRUE(eventually([&] { return !(messages = consumer.poll()).empty(); }));
    EXPECT_EQ(messages.front().record.offset, 6u);
    EXPECT_EQ(messages.size(), 4u);
}

TEST_F(Replication, AFollowerBehindRetentionStartsOver) {
    leader_options_.log.retention_bytes = 3000;
    leader_options_.retention_interval = 10ms;
    start_leader();
    leader_->client().create_topic("t", {2, 5, 1});
    start_follower();
    produce("t", 0, 0, 20);
    produce("t", 1, 0, 20);
    ASSERT_TRUE(follower_reaches(20));
    ASSERT_TRUE(follower_reaches(20, 1));
    follower_.reset();

    produce("t", 0, 20, 400);
    ASSERT_TRUE(eventually([&] { return leader_->client().list_offsets("t", 0).start_offset > 20; }));
    start_follower();
    ASSERT_TRUE(follower_reaches(400));
    EXPECT_GT(follower_->client().list_offsets("t", 0).start_offset, 20u);
    EXPECT_EQ(follower_->client().list_offsets("t", 1).start_offset, 0u) << "the other partition is not affected";
    produce("t", 0, 400, 410);
    ASSERT_TRUE(follower_reaches(410));

    leader_.reset();
    follower_.reset();
    const Stored leader = stored(folder("leader"), "t", 0);
    const Stored follower = stored(folder("follower"), "t", 0);
    ASSERT_EQ(follower.start + follower.records.size(), 410u);
    for (size_t i = 0; i < follower.records.size(); ++i) {
        ASSERT_EQ(follower.records[i].value, "value-" + std::to_string(follower.start + i));
    }
    EXPECT_EQ(leader.start + leader.records.size(), 410u);
}

// Its own settings can make a follower delete everything, while the leader
// still has the message before the end. Then there is nothing to compare.
TEST_F(Replication, AFollowerWithAnEmptyLogGoesOnWhereItWas) {
    follower_options_.log.retention_ms = 1;
    follower_options_.retention_interval = 10ms;
    start_leader();
    leader_->client().create_topic("t");
    start_follower();
    produce("t", 0, 0, 10);
    ASSERT_TRUE(follower_reaches(10));
    ASSERT_TRUE(eventually([&] { return follower_->client().list_offsets("t", 0).start_offset == 10; }));
    start_follower();
    produce("t", 0, 10, 12);
    EXPECT_TRUE(follower_reaches(12));
}

TEST_F(Replication, ALongerCopyIsLeftAlone) {
    start_leader();
    leader_->client().create_topic("t");
    leader_->client().create_topic("other");
    start_follower();
    produce("t", 0, 0, 10);
    ASSERT_TRUE(follower_reaches(10));
    follower_.reset();
    leader_.reset();
    const Stored before = stored(folder("follower"), "t", 0);

    // The leader's disk was replaced.
    fs::remove_all(folder("leader"));
    start_leader();
    leader_->client().create_topic("t");
    leader_->client().create_topic("other");
    for (int i = 0; i < 3; ++i) leader_->client().produce("t", 0, {make_record("new")});
    testing::internal::CaptureStderr();
    start_follower();
    leader_->client().produce("other", 0, {make_record("x")});
    EXPECT_TRUE(eventually([&] { return end_of(*follower_, "other") == 1; })) << "other topics go on";
    std::this_thread::sleep_for(300ms);
    // Even once the leader's log has grown past it.
    for (int i = 0; i < 20; ++i) leader_->client().produce("t", 0, {make_record("new")});
    std::this_thread::sleep_for(300ms);
    follower_.reset();
    const std::string output = testing::internal::GetCapturedStderr();
    EXPECT_THAT(output, testing::HasSubstr("t/0: STOPPED COPYING. This copy goes up to 10, but the leader's log only"));
    EXPECT_EQ(stored(folder("follower"), "t", 0), before);

    // Started again now, the lengths no longer show it, but the checksum does.
    testing::internal::CaptureStderr();
    start_follower();
    std::this_thread::sleep_for(300ms);
    follower_.reset();
    EXPECT_THAT(testing::internal::GetCapturedStderr(),
                testing::HasSubstr("t/0: STOPPED COPYING. The last message here, 9, is a different one on the leader"));
    EXPECT_EQ(stored(folder("follower"), "t", 0), before);
}

TEST_F(Replication, RetentionSparesWhatIsNotConfirmed) {
    leader_options_.wait_for_followers = 1;
    leader_options_.follower_timeout = 1ms;
    leader_options_.log.retention_bytes = 0;
    leader_options_.retention_interval = 5ms;
    start_leader();
    leader_->client().create_topic("t");
    FakeFollower follower(*leader_, 77);
    for (int i = 0; i < 200; ++i) {
        EXPECT_EQ(error_of([&] { produce("t", 0, i, i + 1); }), ErrorCode::kNotConfirmed);
    }
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(leader_->client().list_offsets("t", 0).start_offset, 0u);
    while (follower.next() < 200) follower.save();
    follower.report();
    EXPECT_TRUE(eventually([&] { return leader_->client().list_offsets("t", 0).start_offset > 100; }));
}

TEST_F(Replication, TakingOver) {
    leader_options_.wait_for_followers = 1;
    start_leader();
    leader_->client().create_topic("t");
    start_follower();
    ASSERT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 0, 1); }) == ErrorCode::kNone; }));
    produce("t", 0, 1, 50);
    leader_.reset();
    follower_.reset();
    const Stored lost = stored(folder("leader"), "t", 0);
    fs::remove_all(folder("leader"));

    TestBroker promoted(follower_options_);
    client::Client client = promoted.client();
    std::vector<Record> copied;
    while (copied.size() < lost.records.size()) {
        const auto part = decode_records(client.fetch(fetch(copied.size())).partitions.at(0).records);
        ASSERT_FALSE(part.empty());
        copied.insert(copied.end(), part.begin(), part.end());
    }
    EXPECT_EQ(copied, lost.records);
    EXPECT_EQ(client.produce("t", 0, {make_record("first after the takeover")}), 50u);

    client::ConsumerOptions options;
    options.client = promoted.client_options();
    options.group = "g";
    options.topic = "t";
    EXPECT_EQ(client::Consumer(options).poll().at(0).record.offset, 0u) << "groups start at the oldest message";
}

// A dead letter does not wait for followers. If the leader is lost before one
// has it, the new leader still has the original, and it fails there again.
TEST_F(Replication, ADeadLetterThatNoFollowerHasIsMadeAgain) {
    leader_options_.wait_for_followers = 1;
    start_leader();
    leader_->client().create_topic("t", {1, 1, 1});
    start_follower();
    ASSERT_TRUE(eventually([&] { return error_of([&] { produce("t", 0, 0, 1); }) == ErrorCode::kNone; }));
    follower_.reset();

    client::ConsumerOptions options;
    options.group = "g";
    options.topic = "t";
    const auto fail_once = [&](const TestBroker& broker) {
        options.client = broker.client_options();
        client::Consumer consumer(options);
        const auto messages = consumer.poll();
        ASSERT_EQ(messages.size(), 1u);
        EXPECT_TRUE(consumer.nack(messages[0], "bad").dead_lettered);
    };
    fail_once(*leader_);
    EXPECT_EQ(leader_->client().describe_group("g", "t").partitions.at(0).committed, 1u);
    EXPECT_EQ(leader_->client().list_offsets("t.dlq", 0).end_offset, 0u) << "not confirmed, so not visible";
    leader_.reset();
    EXPECT_EQ(values(stored(folder("leader"), "t.dlq", 0)), std::vector<std::string>{"value-0"});
    fs::remove_all(folder("leader"));

    TestBroker promoted(follower_options_);
    fail_once(promoted);
    EXPECT_EQ(promoted.client().list_offsets("t.dlq", 0).end_offset, 1u);
}

TEST_F(Replication, ATopicWithOtherSettingsIsNotCopied) {
    start_leader();
    leader_->client().create_topic("t", {2, 5, 1});
    produce("t", 0, 0, 3);
    {
        TestBroker alone(follower_options_);
        alone.client().create_topic("t", {1, 5, 1});
    }
    testing::internal::CaptureStderr();
    start_follower();
    std::this_thread::sleep_for(200ms);
    EXPECT_EQ(end_of(*follower_, "t"), 0u);
    follower_.reset();
    EXPECT_THAT(testing::internal::GetCapturedStderr(), testing::HasSubstr("topic t: not copied"));
}

TEST_F(Replication, AFollowerCannotBeFollowed) {
    follower_options_.wait_for_followers = 1;
    leader_port_ = 1;
    EXPECT_EQ(error_of([&] { new_follower(follower_options_); }), ErrorCode::kInvalidArgument);
    follower_options_.wait_for_followers = 0;

    leader_port_ = 0;
    start_leader();
    leader_->client().create_topic("t");
    produce("t", 0, 0, 3);
    start_follower();
    ASSERT_TRUE(follower_reaches(3));
    leader_port_ = follower_->port();
    testing::internal::CaptureStderr();
    const auto second = new_follower(options_for("second"));
    std::this_thread::sleep_for(200ms);
    EXPECT_EQ(end_of(*second, "t"), 0u);
    EXPECT_THAT(testing::internal::GetCapturedStderr(), testing::HasSubstr("only keeps a copy"));
}

// Something that accepts connections and never says a word.
TEST_F(Replication, StoppingDoesNotWaitForASilentLeader) {
    net::ServerOptions network;
    network.port = 0;
    struct Silent : net::Handler {
        net::Reply handle(uint64_t, std::string_view, bool may_wait) override {
            net::Reply reply;
            asked = true;
            if (may_wait) reply.wait = net::Reply::Wait{[] { return false; }, 1h};
            return reply;
        }
        void disconnected(uint64_t) override {}
        std::atomic<bool> asked{false};
    } silent;
    net::Server server(network, silent);
    std::thread thread([&] { server.run(); });
    leader_port_ = server.port();
    start_follower();
    EXPECT_TRUE(eventually([&] { return silent.asked.load(); }));
    const auto start = std::chrono::steady_clock::now();
    follower_.reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 2s);
    server.stop();
    thread.join();
}

TEST(FollowerNumber, IsKeptInTheDataFolder) {
    const TempDir dir;
    const uint64_t number = follower_number(dir.path());
    EXPECT_NE(number, 0u);
    EXPECT_EQ(follower_number(dir.path()), number);
    const TempDir other;
    EXPECT_NE(follower_number(other.path()), number);
    for (const std::string damaged : {"", "0\n", "12", "12x\n", "99999999999999999999999\n"}) {
        write_file(dir.path() / "follower.id", damaged);
        const uint64_t again = follower_number(dir.path());
        EXPECT_NE(again, 0u) << damaged;
        EXPECT_NE(again, 12u) << damaged;
        EXPECT_EQ(follower_number(dir.path()), again);
    }
}
