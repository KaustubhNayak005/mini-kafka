#include "broker/broker.h"

#include <atomic>
#include <random>
#include <thread>

#include "protocol/messages.h"
#include "test_util.h"

using namespace mk;
using namespace mk::protocol;
using namespace mk::test;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

// These tests talk to the broker in raw frames, the way the server does, but
// without a network in between.
std::string frame_without_size(const std::string& frame) {
    return frame.substr(4);
}

struct Answer {
    ResponseHeader header;
    std::string body;
    bool close = false;
};

Answer read_reply(const net::Reply& reply) {
    std::string all;
    for (const auto& chunk : reply.chunks) {
        all += chunk.bytes;
        if (chunk.file.length > 0) all += read_slice(chunk.file);
    }
    ByteReader r(all);
    EXPECT_EQ(r.num<uint32_t>(), all.size() - 4) << "the frame has the wrong size";
    Answer answer;
    answer.header = ResponseHeader::decode(r);
    answer.body = r.raw(r.remaining());
    answer.close = reply.close;
    return answer;
}

BrokerOptions options_for(const fs::path& dir) {
    BrokerOptions options;
    options.data_dir = dir;
    options.log.fsync = FsyncMode::kNever;
    return options;
}

class BrokerTest : public testing::Test {
protected:
    BrokerTest() { start(options_for(dir_.path() / "data")); }

    void start(const BrokerOptions& options) {
        broker_.reset();
        broker_ = std::make_unique<Broker>(options);
        broker_->set_wake([this] { ++wakes_; });
    }

    // Sends one request and unpacks the answer. A refusal throws mk::Error.
    template <typename Request>
    typename Request::Response call(const Request& request, uint64_t connection = 1) {
        const std::string frame = frame_without_size(request_frame(7, request));
        const Answer answer = read_reply(broker_->handle(connection, frame, false));
        EXPECT_EQ(answer.header.correlation_id, 7u);
        ByteReader r(answer.body);
        if (answer.header.error != ErrorCode::kNone) throw Error(answer.header.error, std::string(r.str()));
        auto response = Request::Response::decode(r);
        r.expect_end();
        return response;
    }

    void create(const std::string& name, TopicConfig config = {}) {
        CreateTopicRequest request;
        request.name = name;
        request.config = config;
        call(request);
    }

    uint64_t produce(const std::string& topic, uint32_t partition, std::vector<Record> records) {
        return call(ProduceRequest{topic, partition, std::move(records)}).base_offset;
    }

    static FetchRequest fetch_from(const std::string& topic, std::vector<FetchRequest::Position> positions,
                                   uint32_t max_bytes = 1 << 20) {
        FetchRequest request;
        request.topic = topic;
        request.max_bytes = max_bytes;
        request.positions = std::move(positions);
        return request;
    }

    net::Reply raw(const FetchRequest& request, bool may_wait) {
        return broker_->handle(1, frame_without_size(request_frame(1, request)), may_wait);
    }

    TempDir dir_;
    std::atomic<int> wakes_{0};
    std::unique_ptr<Broker> broker_;
};

}  // namespace

TEST_F(BrokerTest, PingAndTopics) {
    EXPECT_NO_THROW(call(PingRequest{}));
    create("orders", {3, 4, 500});
    create("events");
    const auto topics = call(ListTopicsRequest{}).topics;
    ASSERT_EQ(topics.size(), 2u);
    EXPECT_EQ(topics[1].name, "orders");
    EXPECT_EQ(call(DescribeTopicRequest{"orders"}).config, (TopicConfig{3, 4, 500}));
    EXPECT_EQ(error_of([&] { create("orders"); }), ErrorCode::kTopicExists);
    EXPECT_EQ(error_of([&] { create("a/b"); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { call(DescribeTopicRequest{"missing"}); }), ErrorCode::kUnknownTopic);
}

TEST_F(BrokerTest, ProduceThenFetch) {
    create("orders", {2, 5, 10});
    Record full = make_record("one", "k");
    full.headers = {{"h", "1"}};
    EXPECT_EQ(produce("orders", 1, {full, make_record("two")}), 0u);
    EXPECT_EQ(produce("orders", 1, {make_record("three")}), 2u);
    EXPECT_EQ(wakes_, 2);

    const auto parts = call(fetch_from("orders", {{0, 0}, {1, 1}})).partitions;
    ASSERT_EQ(parts.size(), 2u);
    EXPECT_EQ(parts[0].partition, 0u);
    EXPECT_TRUE(parts[0].records.empty());
    EXPECT_EQ(parts[1].end_offset, 3u);
    const auto records = decode_records(parts[1].records);
    ASSERT_EQ(records.size(), 2u);
    EXPECT_EQ(records[0].value, "two");
    EXPECT_EQ(records[1].offset, 2u);

    const auto first = decode_records(call(fetch_from("orders", {{1, 0}})).partitions[0].records);
    EXPECT_EQ(first[0].key, "k");
    EXPECT_EQ(first[0].headers, full.headers);
    EXPECT_GT(first[0].timestamp_ms, 0);
    const auto offsets = call(ListOffsetsRequest{"orders", 1});
    EXPECT_EQ(offsets.start_offset, 0u);
    EXPECT_EQ(offsets.end_offset, 3u);
}

TEST_F(BrokerTest, WrongProduceRequestsSaveNothing) {
    BrokerOptions options = options_for(dir_.path() / "small");
    options.max_message_bytes = 100;
    start(options);
    create("orders");
    EXPECT_EQ(error_of([&] { produce("orders", 0, {}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { produce("orders", 1, {make_record("x")}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { produce("missing", 0, {make_record("x")}); }), ErrorCode::kUnknownTopic);

    Record exact = make_record(std::string(80, 'v'), std::string(10, 'k'));
    exact.headers = {{"12345", "67890"}};
    Record over = exact;
    over.headers[0].value += "!";
    EXPECT_EQ(error_of([&] { produce("orders", 0, {exact, over}); }), ErrorCode::kMessageTooLarge);
    Record many = make_record("x");
    many.headers.resize(1001);
    EXPECT_EQ(error_of([&] { produce("orders", 0, {many}); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(call(ListOffsetsRequest{"orders", 0}).end_offset, 0u);
    many.headers.resize(1000);
    EXPECT_NO_THROW(produce("orders", 0, {exact, many}));
}

TEST_F(BrokerTest, ImpossibleMessageLimitIsRefused) {
    BrokerOptions options = options_for(dir_.path() / "other");
    options.max_message_bytes = 0;
    EXPECT_EQ(error_of([&] { Broker broker(options); }), ErrorCode::kInvalidArgument);
}
