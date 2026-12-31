#include "broker/group_coordinator.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <memory>
#include <thread>

#include "common/file.h"
#include "test_util.h"

using namespace mk;
using namespace mk::protocol;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

class GroupTest : public testing::Test {
protected:
    GroupTest() {
        options_.fsync = FsyncMode::kNever;
        open();
    }

    void open() {
        topics_ = std::make_unique<TopicManager>(dir_.path() / "topics", options_);
        offsets_ = std::make_unique<OffsetStore>(dir_.path() / "offsets.log");
        groups_ = std::make_unique<GroupCoordinator>(*topics_, *offsets_);
    }

    void close() {
        groups_.reset();
        offsets_.reset();
        topics_.reset();
    }

    void restart() {
        close();
        open();
    }

    void fill(const std::string& topic, uint32_t partition, int count) {
        for (int i = 0; i < count; ++i) {
            std::vector<Record> one{make_record("m" + std::to_string(i), "key")};
            one[0].headers = {{"trace", "abc"}};
            topics_->get(topic)->partition(partition).append(one);
        }
    }

    // What a power cut can do when messages are not fsynced one by one.
    void cut_log(uint32_t partition, int messages, int keep) {
        const fs::path log =
            dir_.path() / "topics" / "orders" / std::to_string(partition) / (Segment::file_stem(0) + ".log");
        const uint64_t record = fs::file_size(log) / static_cast<uint64_t>(messages);
        fs::resize_file(log, record * static_cast<uint64_t>(keep) + record / 2);
    }

    std::vector<uint32_t> join(uint64_t connection, uint32_t index = 0, uint32_t count = 1,
                               const std::string& group = "g") {
        std::vector<uint32_t> partitions;
        for (const auto& a : join_full(connection, index, count, group).assignments) partitions.push_back(a.partition);
        return partitions;
    }

    JoinGroupResponse join_full(uint64_t connection, uint32_t index = 0, uint32_t count = 1,
                                const std::string& group = "g") {
        return groups_->join(connection, {group, "orders", index, count});
    }

    void commit(uint64_t connection, uint64_t offset, uint32_t partition = 0) {
        groups_->commit(connection, {"g", "orders", partition, offset});
    }

    NackResponse nack(uint64_t connection, uint64_t offset, const std::string& reason = "it broke",
                      uint32_t partition = 0, const std::string& topic = "orders") {
        return groups_->nack(connection, {"g", topic, partition, offset, reason});
    }

    DescribeGroupResponse::Partition describe(uint32_t partition = 0) {
        return groups_->describe({"g", "orders"}).partitions.at(partition);
    }

    std::vector<Record> dead_letters(uint32_t partition = 0) {
        const auto topic = topics_->get("orders.dlq");
        std::vector<Record> all;
        for (uint64_t o = 0; o < topic->partition(partition).end_offset(); ++o) {
            all.push_back(topic->partition(partition).read_one(o));
        }
        return all;
    }

    TempDir dir_;
    LogOptions options_;
    std::unique_ptr<TopicManager> topics_;
    std::unique_ptr<OffsetStore> offsets_;
    std::unique_ptr<GroupCoordinator> groups_;
};

using Partitions = std::vector<uint32_t>;

}  // namespace

TEST_F(GroupTest, PartitionsAreSharedOutWithoutOverlap) {
    topics_->create("orders", {5, 5, 10});
    EXPECT_EQ(join(1, 0, 2), (Partitions{0, 2, 4}));
    EXPECT_EQ(join(2, 1, 2), (Partitions{1, 3}));
    EXPECT_EQ(join(3, 0, 2, "another-group"), (Partitions{0, 2, 4}));  // groups do not disturb each other
    EXPECT_EQ(join(4, 6, 7), Partitions{});                            // more consumers than partitions
}

TEST_F(GroupTest, TakenPartitionsAreRefusedAllOrNothing) {
    topics_->create("orders", {4, 5, 10});
    join(1, 1, 4);  // partition 1
    EXPECT_EQ(error_of([&] { join(2, 0, 1); }), ErrorCode::kPartitionOwned);
    for (const uint32_t p : {0u, 2u, 3u}) EXPECT_FALSE(describe(p).owned) << p;
    EXPECT_TRUE(describe(1).owned);
    groups_->release(1);
    EXPECT_FALSE(describe(1).owned);
    EXPECT_EQ(join(2, 0, 1), (Partitions{0, 1, 2, 3}));
}

TEST_F(GroupTest, JoiningAgainReplacesTheOldAssignment) {
    topics_->create("orders", {4, 5, 10});
    join(1, 0, 1);
    EXPECT_EQ(join(1, 0, 2), (Partitions{0, 2}));
    EXPECT_EQ(join(2, 1, 2), (Partitions{1, 3}));
    // A refused change leaves the connection with what it had.
    EXPECT_EQ(error_of([&] { join(1, 0, 1); }), ErrorCode::kPartitionOwned);
    EXPECT_TRUE(describe(0).owned);
    EXPECT_NO_THROW(commit(1, 0, 2));
}

TEST_F(GroupTest, WrongJoinsAreRefused) {
    topics_->create("orders", {});
    EXPECT_EQ(error_of([&] { join(1, 1, 1); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { join(1, 0, 0); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { join(1, 0, 1, ""); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { join(1, 0, 1, "a b"); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { groups_->join(1, {"g", "missing", 0, 1}); }), ErrorCode::kUnknownTopic);
    EXPECT_NO_THROW(groups_->release(1));  // never joined anything
}

TEST_F(GroupTest, OnlyTheOwnerMayCommitOrNack) {
    topics_->create("orders", {2, 5, 10});
    fill("orders", 0, 3);
    fill("orders", 1, 3);
    EXPECT_EQ(error_of([&] { commit(1, 1); }), ErrorCode::kNotOwner);
    join(1, 0, 2);
    EXPECT_NO_THROW(commit(1, 1));
    EXPECT_EQ(error_of([&] { commit(1, 1, 1); }), ErrorCode::kNotOwner);  // the other partition
    EXPECT_EQ(error_of([&] { commit(2, 1); }), ErrorCode::kNotOwner);
    EXPECT_EQ(error_of([&] { nack(2, 1); }), ErrorCode::kNotOwner);
    groups_->release(1);
    EXPECT_EQ(error_of([&] { commit(1, 2); }), ErrorCode::kNotOwner);
    EXPECT_EQ(describe().committed, 1u);
}

TEST_F(GroupTest, ContinuesWhereItStoppedAfterARestart) {
    topics_->create("orders", {});
    fill("orders", 0, 10);
    EXPECT_EQ(join_full(1).assignments.at(0).offset, 0u);
    commit(1, 4);
    nack(1, 6);
    restart();
    const auto a = join_full(1).assignments.at(0);
    EXPECT_EQ(a.offset, 6u);
    EXPECT_EQ(a.attempts, 1u);
    EXPECT_EQ(describe().lag(), 4u);
}

TEST_F(GroupTest, CommitsOutsideTheLogAreRefused) {
    topics_->create("orders", {});
    fill("orders", 0, 3);
    join(1);
    EXPECT_NO_THROW(commit(1, 3));  // everything is done
    EXPECT_EQ(error_of([&] { commit(1, 4); }), ErrorCode::kOffsetOutOfRange);
    EXPECT_EQ(error_of([&] { nack(1, 3); }), ErrorCode::kOffsetOutOfRange);  // there is no such message yet
    EXPECT_NO_THROW(commit(1, 0));                                           // replay
    EXPECT_EQ(describe().committed, 0u);
}

TEST_F(GroupTest, FailuresAreCountedAndThePauseGrows) {
    topics_->create("orders", {1, 0, 1000});
    fill("orders", 0, 2);
    join(1);
    const std::vector<uint32_t> expected{1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000};
    for (uint32_t i = 0; i < expected.size(); ++i) {
        const NackResponse r = nack(1, 0);
        EXPECT_EQ(r.attempts, i + 1);
        EXPECT_EQ(r.retry_after_ms, expected[i]);
        EXPECT_FALSE(r.dead_lettered);
    }
    for (int i = 0; i < 100; ++i) nack(1, 0);  // far enough to overflow a careless shift
    EXPECT_EQ(nack(1, 0).retry_after_ms, 60000u);
    EXPECT_EQ(describe().attempts, 109u);
    EXPECT_EQ(describe().committed, 0u);
    EXPECT_EQ(topics_->find("orders.dlq"), nullptr);  // 0 attempts means never give up
}

TEST_F(GroupTest, CountingStartsAgainForTheNextMessage) {
    topics_->create("orders", {1, 5, 10});
    fill("orders", 0, 5);
    join(1);
    nack(1, 0);
    nack(1, 0);
    commit(1, 0);  // "everything before 0 is done" says nothing about message 0
    EXPECT_EQ(describe().attempts, 2u);
    commit(1, 1);
    EXPECT_EQ(describe().attempts, 0u);
    EXPECT_EQ(nack(1, 3).attempts, 1u);  // and 1 and 2 are done
    EXPECT_EQ(describe().committed, 3u);
}

TEST_F(GroupTest, GivesUpAfterMaxAttemptsAndKeepsTheMessage) {
    topics_->create("orders", {2, 3, 10});
    fill("orders", 1, 4);
    join(1);
    nack(1, 2, "first", 1);
    restart();  // the count survives this
    join(1);
    nack(1, 2, "second", 1);
    const NackResponse last = nack(1, 2, std::string(5000, 'e'), 1);
    EXPECT_TRUE(last.dead_lettered);
    EXPECT_EQ(last.attempts, 3u);
    EXPECT_EQ(last.dead_letter_topic, "orders.dlq");
    EXPECT_EQ(describe(1).committed, 3u);
    EXPECT_EQ(describe(1).attempts, 0u);

    const std::vector<Record> dead = dead_letters(1);
    ASSERT_EQ(dead.size(), 1u);
    EXPECT_EQ(dead[0].value, "m2");
    EXPECT_EQ(dead[0].key, "key");
    EXPECT_EQ(dead[0].headers, (std::vector<Header>{{"trace", "abc"},
                                                    {"x-original-topic", "orders"},
                                                    {"x-original-partition", "1"},
                                                    {"x-original-offset", "2"},
                                                    {"x-group", "g"},
                                                    {"x-attempts", "3"},
                                                    {"x-error", std::string(1000, 'e')}}));
}

TEST_F(GroupTest, OneAttemptMeansNoRetry) {
    topics_->create("orders", {1, 1, 10});
    fill("orders", 0, 1);
    join(1);
    EXPECT_TRUE(nack(1, 0).dead_lettered);
    EXPECT_EQ(describe().lag(), 0u);
}

TEST_F(GroupTest, DeadLettersAreNeverDeadLetteredAgain) {
    topics_->create("orders", {1, 1, 10});
    fill("orders", 0, 1);
    join(1);
    nack(1, 0);
    groups_->join(1, {"g", "orders.dlq", 0, 1});
    for (int i = 0; i < 10; ++i) EXPECT_FALSE(nack(1, 0, "still broken", 0, "orders.dlq").dead_lettered);
    EXPECT_EQ(dead_letters().size(), 1u);
    EXPECT_EQ(topics_->find("orders.dlq.dlq"), nullptr);

    // Even if somebody created the topic themselves with a limit.
    topics_->create("own.dlq", {1, 2, 10});
    fill("own.dlq", 0, 1);
    groups_->join(1, {"g", "own.dlq", 0, 1});
    for (int i = 0; i < 5; ++i) EXPECT_FALSE(nack(1, 0, "x", 0, "own.dlq").dead_lettered);
}

TEST_F(GroupTest, SmallerDeadLetterTopicTakesEveryPartition) {
    topics_->create("orders.dlq", {2, 5, 10});
    topics_->create("orders", {5, 1, 10});
    fill("orders", 4, 1);
    join(1);
    EXPECT_TRUE(nack(1, 0, "x", 4).dead_lettered);
    EXPECT_EQ(dead_letters(0).size(), 1u);
}

// The broker dies after saving the dead letter but before noting that the
// group has moved on. The message may appear twice, but must not disappear.
TEST_F(GroupTest, CrashInTheMiddleOfDeadLetteringDuplicatesButNeverLoses) {
    topics_->create("orders", {1, 2, 10});
    fill("orders", 0, 2);
    join(1);
    nack(1, 0);
    const std::string before = read_file(dir_.path() / "offsets.log");
    EXPECT_TRUE(nack(1, 0).dead_lettered);
    close();
    write_file(dir_.path() / "offsets.log", before);  // the last step never happened
    open();

    const auto a = join_full(1).assignments.at(0);
    EXPECT_EQ(a.offset, 0u);
    EXPECT_EQ(a.attempts, 1u);
    EXPECT_TRUE(nack(1, 0).dead_lettered);
    EXPECT_EQ(join_full(1).assignments.at(0).offset, 1u);
    const std::vector<Record> dead = dead_letters();
    ASSERT_EQ(dead.size(), 2u);
    EXPECT_EQ(dead[0].value, "m0");
    EXPECT_EQ(dead[1].value, "m0");
}

TEST_F(GroupTest, IfTheDeadLetterCannotBeSavedTheMessageStays) {
    topics_->create("orders", {1, 1, 10});
    fill("orders", 0, 2);
    fs::create_directories(dir_.path() / "topics" / "orders.dlq" / "in the way");
    join(1);
    EXPECT_EQ(error_of([&] { nack(1, 0); }), ErrorCode::kStorage);
    EXPECT_EQ(join_full(1).assignments.at(0).offset, 0u);
    fs::remove_all(dir_.path() / "topics" / "orders.dlq");
    EXPECT_TRUE(nack(1, 0).dead_lettered);
}

TEST_F(GroupTest, StartsAtTheOldestMessageLeftAfterRetention) {
    options_.segment_bytes = 200;
    options_.retention_bytes = 300;
    restart();
    topics_->create("orders", {1, 5, 10});
    fill("orders", 0, 50);
    join(1);
    commit(1, 2);
    nack(1, 2);
    Log& log = topics_->get("orders")->partition(0);
    ASSERT_GT(log.enforce_retention(now_ms()), 0u);
    ASSERT_GT(log.start_offset(), 2u);

    const auto a = join_full(1).assignments.at(0);
    EXPECT_EQ(a.offset, log.start_offset());
    EXPECT_EQ(a.attempts, 0u);  // those failures belonged to a message that is gone
    EXPECT_EQ(describe().lag(), 50 - log.start_offset());
    EXPECT_EQ(error_of([&] { nack(1, 2); }), ErrorCode::kOffsetOutOfRange);
    EXPECT_EQ(error_of([&] { commit(1, 2); }), ErrorCode::kOffsetOutOfRange);
    EXPECT_NO_THROW(commit(1, a.offset));
    EXPECT_EQ(describe().committed, a.offset);
}

TEST_F(GroupTest, StartsAtTheEndIfTheLogIsShorterThanTheCommit) {
    topics_->create("orders", {});
    fill("orders", 0, 10);
    join(1);
    commit(1, 10);
    close();
    cut_log(0, 10, 5);
    open();
    EXPECT_EQ(join_full(1).assignments.at(0).offset, 5u);
}

TEST_F(GroupTest, RewindTouchesOnlyWhatPointsPastTheEnd) {
    topics_->create("orders", {4, 9, 10});
    for (uint32_t p = 0; p < 4; ++p) fill("orders", p, 10);
    join(1);
    nack(1, 9, "x", 0);  // on a message that will be lost
    nack(1, 3, "x", 1);  // on one that will survive
    nack(1, 5, "x", 2);  // on the first one that will be lost
    commit(1, 10, 3);    // at the end of a log that stays whole
    offsets_->put({"g", "unknown-topic", 0}, {77, 1});
    offsets_->put({"g", "orders", 99}, {77, 1});  // no such partition
    close();
    for (const uint32_t p : {0u, 1u, 2u}) cut_log(p, 10, 5);
    open();
    groups_->rewind_to_log_ends();
    restart();  // it was saved, too

    using Progress = OffsetStore::Progress;
    EXPECT_EQ(offsets_->get({"g", "orders", 0}), (Progress{5, 0}));
    EXPECT_EQ(offsets_->get({"g", "orders", 1}), (Progress{3, 1}));
    EXPECT_EQ(offsets_->get({"g", "orders", 2}), (Progress{5, 0}));
    EXPECT_EQ(offsets_->get({"g", "orders", 3}), (Progress{10, 0}));
    EXPECT_EQ(offsets_->get({"g", "unknown-topic", 0}), (Progress{77, 1}));
    EXPECT_EQ(offsets_->get({"g", "orders", 99}), (Progress{77, 1}));
}

TEST_F(GroupTest, DescribeShowsPartitionsNobodyTouched) {
    topics_->create("orders", {2, 5, 10});
    fill("orders", 1, 3);
    EXPECT_EQ(groups_->describe({"never-seen", "orders"}).partitions.size(), 2u);
    EXPECT_FALSE(describe(1).committed.has_value());
    EXPECT_EQ(describe(1).lag(), 3u);
    EXPECT_FALSE(describe(1).owned);
}

TEST_F(GroupTest, ConsumersComingAndGoingNeverShareAPartition) {
    topics_->create("orders", {4, 3, 0});
    for (uint32_t p = 0; p < 4; ++p) fill("orders", p, 20);
    std::array<std::atomic<int>, 4> holders{};
    std::atomic<int> turns{0};
    std::vector<std::thread> threads;
    for (uint64_t c = 1; c <= 4; ++c) {
        threads.emplace_back([&, c] {
            for (int round = 0; round < 60; ++round) {
                const auto index = static_cast<uint32_t>((c + static_cast<uint64_t>(round)) % 2);
                JoinGroupResponse mine;
                if (error_of([&] { mine = join_full(c, index, 2); }) != ErrorCode::kNone) {
                    std::this_thread::yield();
                    continue;
                }
                for (const auto& a : mine.assignments) EXPECT_EQ(holders[a.partition].fetch_add(1), 0);
                for (const auto& a : mine.assignments) {
                    if (a.offset < 20) nack(c, a.offset, "x", a.partition);
                    commit(c, std::min<uint64_t>(a.offset + 1, 20), a.partition);
                    groups_->describe({"g", "orders"});
                }
                for (const auto& a : mine.assignments) --holders[a.partition];
                groups_->release(c);
                ++turns;
            }
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_GT(turns, 0);
    for (uint32_t p = 0; p < 4; ++p) EXPECT_FALSE(describe(p).owned);
}
