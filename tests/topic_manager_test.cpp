#include "broker/topic_manager.h"

#include <atomic>
#include <functional>
#include <mutex>
#include <set>
#include <thread>

#include "test_util.h"

using namespace mk;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

LogOptions fast() {
    LogOptions options;
    options.fsync = FsyncMode::kNever;
    return options;
}

std::string message_of(const std::function<void()>& action) {
    try {
        action();
    } catch (const Error& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(Names, OnlySafeOnesAreAllowed) {
    for (const std::string good : {"orders", "a", "A-b_c.9", "orders.dlq"}) EXPECT_TRUE(is_valid_name(good)) << good;
    EXPECT_TRUE(is_valid_name(std::string(200, 'a')));
    EXPECT_FALSE(is_valid_name(std::string(201, 'a')));
    for (const std::string bad : {"", ".", "..", ".hidden", "../etc", "a/b", "a b", "caf\xC3\xA9", "a\n"}) {
        EXPECT_FALSE(is_valid_name(bad)) << bad;
    }
    EXPECT_FALSE(is_valid_name(std::string_view("a\0b", 3)));
}

TEST(TopicManager, CreateGetAndList) {
    const TempDir dir;
    TopicManager topics(dir.path() / "topics", fast());
    EXPECT_TRUE(topics.all().empty());
    topics.create("orders", {3, 7, 250});
    topics.create("events", {});

    const auto orders = topics.get("orders");
    EXPECT_EQ(orders->name, "orders");
    EXPECT_EQ(orders->config, (protocol::TopicConfig{3, 7, 250}));
    EXPECT_EQ(orders->partitions.size(), 3u);
    ASSERT_EQ(topics.all().size(), 2u);
    EXPECT_EQ(topics.all()[0]->name, "events");
    EXPECT_EQ(topics.all()[1], orders);
}

TEST(TopicManager, WrongRequestsAreRefused) {
    const TempDir dir;
    TopicManager topics(dir.path(), fast());
    topics.create("orders", {});
    EXPECT_EQ(error_of([&] { topics.create("orders", {}); }), ErrorCode::kTopicExists);
    EXPECT_EQ(error_of([&] { topics.create("../orders", {}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { topics.create("none", {0, 1, 1}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { topics.create("many", {kMaxPartitions + 1, 1, 1}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { topics.create("slow", {1, 1, kMaxRetryBackoffMs + 1}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { topics.get("missing"); }), ErrorCode::kUnknownTopic);
    EXPECT_EQ(topics.find("missing"), nullptr);
    EXPECT_EQ(error_of([&] { topics.get("orders")->partition(1); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(topics.all().size(), 1u);
}

TEST(TopicManager, TopicsAndTheirMessagesSurviveARestart) {
    const TempDir dir;
    {
        TopicManager topics(dir.path(), fast());
        const auto orders = topics.create("orders", {2, 9, 50});
        std::vector<Record> one{make_record("hello")};
        orders->partition(1).append(one);
    }
    const TopicManager topics(dir.path(), fast());
    const auto orders = topics.get("orders");
    EXPECT_EQ(orders->config, (protocol::TopicConfig{2, 9, 50}));
    EXPECT_EQ(orders->partition(0).end_offset(), 0u);
    EXPECT_EQ(orders->partition(1).read_one(0).value, "hello");
}

TEST(TopicManager, HalfCreatedTopicIsClearedAway) {
    const TempDir dir;
    fs::create_directories(dir.path() / ".tmp-orders" / "0");
    TopicManager topics(dir.path(), fast());
    EXPECT_TRUE(topics.all().empty());
    EXPECT_FALSE(fs::exists(dir.path() / ".tmp-orders"));
    topics.create("orders", {});
    EXPECT_TRUE(fs::exists(dir.path() / "orders" / "topic.meta"));
}

TEST(TopicManager, FailedCreationLeavesNothingBehind) {
    const TempDir dir;
    TopicManager topics(dir.path(), fast());
    // Something the broker does not know about is in the way.
    fs::create_directories(dir.path() / "orders" / "in the way");
    EXPECT_EQ(error_of([&] { topics.create("orders", {}); }), ErrorCode::kStorage);
    EXPECT_FALSE(fs::exists(dir.path() / ".tmp-orders"));
    EXPECT_TRUE(fs::exists(dir.path() / "orders" / "in the way"));  // not ours to delete
    EXPECT_EQ(error_of([&] { topics.get("orders"); }), ErrorCode::kUnknownTopic);

    fs::remove_all(dir.path() / "orders");
    EXPECT_NO_THROW(topics.create("orders", {}));
}

TEST(TopicManager, DamagedSettingsStopTheStartWithAClearMessage) {
    const std::vector<std::string> damaged{
        "",
        "version=1\npartitions=2\nmax_attempts=5\n",                                     // one is missing
        "version=1\npartitions=2\nmax_attempts=5\nretry_backoff_ms=10",                  // cut off
        "version=1\npartitions=two\nmax_attempts=5\nretry_backoff_ms=10\n",              // not a number
        "version=1\npartitions=2x\nmax_attempts=5\nretry_backoff_ms=10\n",               // nor this
        "version=1\npartitions=0\nmax_attempts=5\nretry_backoff_ms=10\n",                // impossible
        "version=1\npartitions=2\npartitions=2\nmax_attempts=5\nretry_backoff_ms=10\n",  // twice
        "version=1\npartitions=2\nmax_attempts=5\nretry_backoff_ms=10\ncolour=3\n",      // unknown
        "version=2\npartitions=2\nmax_attempts=5\nretry_backoff_ms=10\n",                // from the future
        std::string(60, '\0'),
    };
    for (const std::string& text : damaged) {
        const TempDir dir;
        { TopicManager(dir.path(), fast()).create("orders", {2, 5, 10}); }
        write_file(dir.path() / "orders" / "topic.meta", text);
        EXPECT_EQ(error_of([&] { TopicManager(dir.path(), fast()); }), ErrorCode::kCorruptData) << text;
        EXPECT_THAT(message_of([&] { TopicManager(dir.path(), fast()); }), testing::HasSubstr("topic.meta"));
    }
    const TempDir dir;
    { TopicManager(dir.path(), fast()).create("orders", {}); }
    fs::remove(dir.path() / "orders" / "topic.meta");
    EXPECT_EQ(error_of([&] { TopicManager(dir.path(), fast()); }), ErrorCode::kCorruptData);
}

// Starting anyway would show an empty partition where there used to be data.
TEST(TopicManager, MissingPartitionFolderStopsTheStart) {
    const TempDir dir;
    { TopicManager(dir.path(), fast()).create("orders", {3, 5, 10}); }
    fs::remove_all(dir.path() / "orders" / "1");
    EXPECT_EQ(error_of([&] { TopicManager(dir.path(), fast()); }), ErrorCode::kCorruptData);
    EXPECT_FALSE(fs::exists(dir.path() / "orders" / "1"));
}

TEST(TopicManager, DeadLetterTopicIsMadeOnceAndNeverGivesUp) {
    const TempDir dir;
    const std::string longest(200, 'a');
    {
        TopicManager topics(dir.path(), fast());
        const auto source = topics.create(longest, {4, 3, 20});
        const auto dead = topics.dead_letter_topic_for(*source);
        EXPECT_EQ(dead->name, longest + ".dlq");
        EXPECT_EQ(dead->config, (protocol::TopicConfig{4, 0, 20}));
        EXPECT_TRUE(is_dead_letter_topic(dead->name));
        EXPECT_FALSE(is_dead_letter_topic(source->name));
        EXPECT_EQ(topics.dead_letter_topic_for(*source), dead);
    }
    EXPECT_EQ(TopicManager(dir.path(), fast()).all().size(), 2u);
}

TEST(TopicManager, AnExistingDeadLetterTopicIsUsedAsItIs) {
    const TempDir dir;
    TopicManager topics(dir.path(), fast());
    const auto mine = topics.create("orders.dlq", {1, 5, 10});
    EXPECT_EQ(topics.dead_letter_topic_for(*topics.create("orders", {4, 5, 10})), mine);
}

TEST(TopicManager, ManyThreadsCreatingTheSameTopicsGetOneEach) {
    const TempDir dir;
    TopicManager topics(dir.path(), fast());
    const auto source = topics.create("source", {});
    std::atomic<int> created{0};
    std::atomic<int> refused{0};
    std::mutex mutex;
    std::set<const Topic*> dead;
    std::vector<std::thread> threads;
    for (int t = 0; t < 6; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 10; ++i) {
                const std::string name = "topic-" + std::to_string(i);
                const ErrorCode result = error_of([&] { topics.create(name, {}); });
                ++(result == ErrorCode::kNone ? created : refused);
                EXPECT_EQ(topics.get(name)->name, name);
                topics.all();
            }
            const auto topic = topics.dead_letter_topic_for(*source);
            std::lock_guard lock(mutex);
            dead.insert(topic.get());
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(created, 10);
    EXPECT_EQ(refused, 50);
    EXPECT_EQ(dead.size(), 1u);
    EXPECT_EQ(topics.all().size(), 12u);
}
