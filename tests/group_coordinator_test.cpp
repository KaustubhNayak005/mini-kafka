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
