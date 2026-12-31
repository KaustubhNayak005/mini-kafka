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
