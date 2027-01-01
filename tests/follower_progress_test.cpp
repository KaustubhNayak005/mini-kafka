#include "broker/follower_progress.h"

#include <random>
#include <thread>

#include "test_util.h"

using namespace mk;

// The example from docs/REPLICATION.md: three followers at 118, 110 and 95.
TEST(ConfirmedEnd, IsTheNthLargestPosition) {
    const uint64_t expected[] = {118, 110, 95};
    for (uint32_t needed = 1; needed <= 3; ++needed) {
        SCOPED_TRACE(needed);
        ConfirmedEnd confirmed(needed, 0);
        confirmed.saved_by(1, 95);
        confirmed.saved_by(2, 118);
        confirmed.saved_by(3, 110);
        EXPECT_EQ(confirmed.end(), expected[needed - 1]);
    }
}

TEST(ConfirmedEnd, SaysWhetherAnythingWasConfirmed) {
    ConfirmedEnd confirmed(2, 10);
    EXPECT_EQ(confirmed.end(), 10u);
    EXPECT_FALSE(confirmed.saved_by(1, 10));
    EXPECT_FALSE(confirmed.saved_by(1, 20));
    EXPECT_FALSE(confirmed.saved_by(1, 30)) << "the same follower twice is still one";
    EXPECT_EQ(confirmed.end(), 10u);
    EXPECT_TRUE(confirmed.saved_by(2, 25));
    EXPECT_EQ(confirmed.end(), 25u);
    EXPECT_FALSE(confirmed.saved_by(2, 25));
    EXPECT_TRUE(confirmed.saved_by(2, 40));
    EXPECT_EQ(confirmed.end(), 30u);
}

TEST(ConfirmedEnd, NeverGoesBack) {
    ConfirmedEnd confirmed(1, 0);
    EXPECT_TRUE(confirmed.saved_by(1, 50));
    EXPECT_FALSE(confirmed.saved_by(1, 20));
    EXPECT_FALSE(confirmed.saved_by(2, 30));
    EXPECT_EQ(confirmed.end(), 50u);
}

// With fsync "never" a follower can come back with less than it had reported.
TEST(ConfirmedEnd, AFollowerThatLostMessagesCountsOnlyForWhatItHasNow) {
    ConfirmedEnd confirmed(2, 0);
    confirmed.saved_by(1, 100);
    confirmed.saved_by(1, 60);
    confirmed.saved_by(2, 80);
    EXPECT_EQ(confirmed.end(), 60u);
    confirmed.saved_by(2, 50);
    confirmed.saved_by(1, 90);
    EXPECT_EQ(confirmed.end(), 60u) << "follower 2 no longer has 60 to 80";
}

// Compares with the obvious way to do it: remember everybody, sort, count.
TEST(ConfirmedEnd, AgreesWithASimpleModel) {
    std::mt19937 random(3);
    for (int run = 0; run < 300; ++run) {
        const uint32_t needed = 1 + random() % 4;
        const uint64_t start = random() % 20;
        ConfirmedEnd confirmed(needed, start);
        std::map<uint64_t, uint64_t> positions;
        uint64_t expected = start;
        for (int step = 0; step < 200; ++step) {
            const uint64_t follower = 1 + random() % 6;
            uint64_t& position = positions[follower];
            position = random() % 10 == 0 ? position / 2 : position + random() % 9;
            confirmed.saved_by(follower, position);
            std::vector<uint64_t> sorted;
            for (const auto& [id, offset] : positions) sorted.push_back(offset);
            std::sort(sorted.rbegin(), sorted.rend());
            if (sorted.size() >= needed) expected = std::max(expected, sorted[needed - 1]);
            ASSERT_EQ(confirmed.end(), expected) << "run " << run << ", step " << step;
        }
    }
}

TEST(ConfirmedEnd, ManyThreads) {
    ConfirmedEnd confirmed(2, 0);
    std::vector<std::thread> followers;
    for (uint64_t id = 1; id <= 3; ++id) {
        followers.emplace_back([&, id] {
            uint64_t last = 0;
            for (uint64_t offset = 1; offset <= 5000; ++offset) {
                confirmed.saved_by(id, offset);
                EXPECT_GE(confirmed.end(), last);
                last = confirmed.end();
            }
        });
    }
    for (std::thread& t : followers) t.join();
    EXPECT_EQ(confirmed.end(), 5000u);
}

TEST(ConnectedFollowers, CountsFollowersAndNotConnections) {
    ConnectedFollowers followers;
    EXPECT_EQ(followers.count(), 0u);
    followers.seen(1, 77);
    followers.seen(1, 77);
    followers.seen(2, 77);
    EXPECT_EQ(followers.count(), 1u);
    followers.seen(3, 88);
    EXPECT_EQ(followers.count(), 2u);
    followers.disconnected(1);
    EXPECT_EQ(followers.count(), 2u);
    followers.disconnected(2);
    EXPECT_EQ(followers.count(), 1u);
    followers.disconnected(2);
    followers.disconnected(99);  // an ordinary client
    EXPECT_EQ(followers.count(), 1u);
    followers.seen(3, 99);  // does not happen, but must not count twice
    EXPECT_EQ(followers.count(), 1u);
    followers.disconnected(3);
    EXPECT_EQ(followers.count(), 0u);
}
