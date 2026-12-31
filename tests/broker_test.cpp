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

TEST_F(BrokerTest, FetchReportsTroubleOfOnePartitionOnly) {
    create("orders", {2, 5, 10});
    produce("orders", 0, {make_record("ok")});
    const auto parts = call(fetch_from("orders", {{0, 0}, {1, 99}})).partitions;
    EXPECT_EQ(parts[0].error, ErrorCode::kNone);
    EXPECT_EQ(decode_records(parts[0].records).size(), 1u);
    EXPECT_EQ(parts[1].error, ErrorCode::kOffsetOutOfRange);
    EXPECT_EQ(parts[1].end_offset, 0u);  // tells the client where it could continue
    EXPECT_EQ(error_of([&] { call(fetch_from("orders", {{2, 0}})); }), ErrorCode::kInvalidArgument);
    EXPECT_EQ(error_of([&] { call(fetch_from("orders", {})); }), ErrorCode::kInvalidArgument);
}

TEST_F(BrokerTest, FetchKeepsToItsLimitsButAlwaysMakesProgress) {
    create("orders", {4, 5, 10});
    for (uint32_t p = 0; p < 4; ++p) {
        std::vector<Record> batch;
        for (int i = 0; i < 20; ++i) batch.push_back(make_record(std::string(500'000, 'x')));
        produce("orders", p, std::move(batch));
    }
    const auto tiny = call(fetch_from("orders", {{0, 0}, {1, 3}}, 0)).partitions;
    EXPECT_EQ(decode_records(tiny[0].records).size(), 1u);
    EXPECT_EQ(decode_records(tiny[1].records).at(0).offset, 3u);

    const auto huge = call(fetch_from("orders", {{0, 0}, {1, 0}, {2, 0}, {3, 0}}, 0xFFFFFFFF)).partitions;
    uint64_t total = 0;
    for (const auto& part : huge) {
        EXPECT_LE(part.records.size(), 8u * 1024 * 1024);
        EXPECT_EQ(part.end_offset, 20u);
        EXPECT_EQ(part.error, ErrorCode::kNone);
        total += part.records.size();
    }
    EXPECT_LE(total, 17u * 1024 * 1024);
    EXPECT_GT(decode_records(huge[0].records).size(), 10u);
}

TEST_F(BrokerTest, FetchWaitsOnlyWhenThereIsNothingToSay) {
    create("orders", {2, 5, 10});
    FetchRequest request = fetch_from("orders", {{0, 0}, {1, 0}});
    EXPECT_FALSE(raw(request, true).wait.has_value());  // max_wait_ms is 0
    request.max_wait_ms = 100;
    EXPECT_FALSE(raw(request, false).wait.has_value());

    const net::Reply waiting = raw(request, true);
    ASSERT_TRUE(waiting.wait.has_value());
    EXPECT_EQ(waiting.wait->limit, 100ms);
    EXPECT_FALSE(waiting.wait->ready());
    produce("orders", 1, {make_record("here")});
    EXPECT_TRUE(waiting.wait->ready());
    EXPECT_FALSE(raw(request, true).wait.has_value());

    request.positions = {{0, 5}};  // out of range: say so at once
    EXPECT_FALSE(raw(request, true).wait.has_value());
    request.positions = {{0, 0}};
    request.max_wait_ms = 0xFFFFFFFF;
    EXPECT_EQ(raw(request, true).wait->limit, 60'000ms);
}

TEST_F(BrokerTest, NonsenseIsAnsweredAndTheConnectionClosed) {
    const auto send = [&](const std::string& frame) { return read_reply(broker_->handle(1, frame, true)); };
    for (const std::string& frame : {std::string(), std::string("abc"), std::string(5, '\0')}) {
        const Answer answer = send(frame);
        EXPECT_EQ(answer.header.error, ErrorCode::kMalformedRequest);
        EXPECT_TRUE(answer.close);
    }
    const std::string frame = frame_without_size(request_frame(9, DescribeTopicRequest{"orders"}));
    Answer answer = send(frame + "x");  // more than the request
    EXPECT_EQ(answer.header.error, ErrorCode::kMalformedRequest);
    EXPECT_EQ(answer.header.correlation_id, 9u);
    answer = send(frame.substr(0, frame.size() - 1));
    EXPECT_EQ(answer.header.error, ErrorCode::kMalformedRequest);
    EXPECT_TRUE(answer.close);

    std::string future = frame;
    future[0] = 99;
    answer = send(future);
    EXPECT_EQ(answer.header.error, ErrorCode::kUnsupportedVersion);
    EXPECT_TRUE(answer.close);

    std::string unknown = frame;
    unknown[1] = 77;
    answer = send(unknown);
    EXPECT_EQ(answer.header.error, ErrorCode::kUnknownApi);
    EXPECT_FALSE(answer.close);  // the frame itself was fine
}

TEST_F(BrokerTest, RandomFramesNeverBreakIt) {
    create("orders", {2, 5, 10});
    produce("orders", 0, {make_record("safe")});
    std::vector<std::string> samples;
    const auto add = [&](const auto& request) { samples.push_back(frame_without_size(request_frame(1, request))); };
    add(ProduceRequest{"orders", 1, {make_record("a", "b")}});
    add(fetch_from("orders", {{0, 0}, {1, 0}}));
    add(JoinGroupRequest{"g", "orders", 0, 1});
    add(CommitRequest{"g", "orders", 0, 1});
    add(NackRequest{"g", "orders", 0, 0, "why"});
    add(DescribeGroupRequest{"g", "orders"});
    add(ListOffsetsRequest{"orders", 0});
    std::mt19937 random(11);
    for (int round = 0; round < 5000; ++round) {
        std::string frame = samples[random() % samples.size()];
        for (int change = 0; change < 1 + round % 3; ++change) {
            // Not the byte that picks the request: a round of random topic
            // creation would only fill the disk.
            const size_t at = random() % frame.size();
            if (at != 1) frame[at] = static_cast<char>(random());
        }
        read_reply(broker_->handle(random() % 3, frame, false));
    }
    EXPECT_EQ(decode_records(call(fetch_from("orders", {{0, 0}})).partitions[0].records).at(0).value, "safe");
}

TEST_F(BrokerTest, GroupWorkflow) {
    create("orders", {1, 2, 40});
    produce("orders", 0, {make_record("good"), make_record("bad"), make_record("last")});
    EXPECT_EQ(call(JoinGroupRequest{"g", "orders", 0, 1}).assignments.at(0).offset, 0u);
    EXPECT_EQ(error_of([&] { call(JoinGroupRequest{"g", "orders", 0, 1}, 2); }), ErrorCode::kPartitionOwned);
    EXPECT_EQ(error_of([&] { call(CommitRequest{"g", "orders", 0, 1}, 2); }), ErrorCode::kNotOwner);

    NackResponse r = call(NackRequest{"g", "orders", 0, 1, "broken"});
    EXPECT_EQ(r.retry_after_ms, 40u);
    const int before = wakes_;
    r = call(NackRequest{"g", "orders", 0, 1, "broken"});
    EXPECT_TRUE(r.dead_lettered);
    EXPECT_GT(wakes_, before);  // somebody may be waiting for dead letters
    EXPECT_EQ(decode_records(call(fetch_from("orders.dlq", {{0, 0}})).partitions[0].records).at(0).value, "bad");

    broker_->disconnected(1);
    EXPECT_EQ(call(JoinGroupRequest{"g", "orders", 0, 1}, 2).assignments.at(0).offset, 2u);
    call(CommitRequest{"g", "orders", 0, 3}, 2);
    const auto group = call(DescribeGroupRequest{"g", "orders"}).partitions.at(0);
    EXPECT_EQ(group.committed, 3u);
    EXPECT_EQ(group.lag(), 0u);
    EXPECT_TRUE(group.owned);
}

TEST_F(BrokerTest, EverythingIsThereAfterARestart) {
    create("orders", {2, 7, 10});
    produce("orders", 1, {make_record("a"), make_record("b")});
    call(JoinGroupRequest{"g", "orders", 0, 1});
    call(CommitRequest{"g", "orders", 1, 1});
    start(options_for(dir_.path() / "data"));

    EXPECT_EQ(call(DescribeTopicRequest{"orders"}).config, (TopicConfig{2, 7, 10}));
    EXPECT_FALSE(call(DescribeGroupRequest{"g", "orders"}).partitions.at(1).owned);  // connections do not survive
    EXPECT_EQ(call(JoinGroupRequest{"g", "orders", 0, 1}).assignments.at(1).offset, 1u);
    EXPECT_EQ(decode_records(call(fetch_from("orders", {{1, 1}})).partitions[0].records).at(0).value, "b");
    EXPECT_EQ(produce("orders", 1, {make_record("c")}), 2u);
}

// A power cut takes the last messages, which the group had already finished.
// New messages then get the same offsets, before the group is back. They must
// not be mistaken for the old ones and skipped.
TEST_F(BrokerTest, NewMessagesAreNotSkippedAfterTheLogLostItsEnd) {
    create("orders");
    std::vector<Record> old;
    for (int i = 0; i < 10; ++i) old.push_back(make_record("old"));
    produce("orders", 0, old);
    call(JoinGroupRequest{"g", "orders", 0, 1});
    call(CommitRequest{"g", "orders", 0, 10});
    broker_.reset();
    const fs::path log = dir_.path() / "data" / "topics" / "orders" / "0" / (Segment::file_stem(0) + ".log");
    fs::resize_file(log, fs::file_size(log) / 10 * 7);

    start(options_for(dir_.path() / "data"));
    std::vector<Record> fresh;
    for (int i = 0; i < 8; ++i) fresh.push_back(make_record("new-" + std::to_string(i)));
    EXPECT_EQ(produce("orders", 0, fresh), 7u);

    const uint64_t from = call(JoinGroupRequest{"g", "orders", 0, 1}).assignments.at(0).offset;
    EXPECT_EQ(from, 7u);
    const auto records = decode_records(call(fetch_from("orders", {{0, from}})).partitions[0].records);
    ASSERT_EQ(records.size(), 8u);
    for (size_t i = 0; i < 8; ++i) EXPECT_EQ(records[i].value, "new-" + std::to_string(i));
}

TEST_F(BrokerTest, OneBrokerPerDataFolder) {
    try {
        const Broker second(options_for(dir_.path() / "data"));
        FAIL() << "expected an error";
    } catch (const Error& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("in use by another broker"));
    }
    broker_.reset();
    EXPECT_NO_THROW(Broker(options_for(dir_.path() / "data")));
}

TEST_F(BrokerTest, OldSegmentsGoAwayInTheBackground) {
    BrokerOptions options = options_for(dir_.path() / "short");
    options.log.segment_bytes = 1000;
    options.log.retention_bytes = 2000;
    options.retention_interval = 10ms;
    start(options);
    create("orders");
    for (int i = 0; i < 100; ++i) produce("orders", 0, {make_record(std::string(100, 'x'))});
    EXPECT_TRUE(eventually([&] { return call(ListOffsetsRequest{"orders", 0}).start_offset > 50; }));
    const auto part = call(fetch_from("orders", {{0, 0}})).partitions.at(0);
    EXPECT_EQ(part.error, ErrorCode::kOffsetOutOfRange);
    EXPECT_GT(part.start_offset, 50u);
    EXPECT_FALSE(call(fetch_from("orders", {{0, 99}})).partitions.at(0).records.empty());
}

class BrokerConcurrency : public BrokerTest, public testing::WithParamInterface<FsyncMode> {};

// Everything at once, as the worker threads would do it. Mostly here for
// ThreadSanitizer, but the counting must come out right too.
TEST_P(BrokerConcurrency, ProducersConsumersAndTheBackgroundThread) {
    BrokerOptions options = options_for(dir_.path() / "busy");
    options.log.fsync = GetParam();
    options.log.segment_bytes = 5000;
    options.fsync_interval = 1ms;
    options.retention_interval = 1ms;
    start(options);
    create("orders", {2, 2, 0});

    constexpr int kProducers = 3;
    constexpr int kEach = 150;
    constexpr uint64_t kPerPartition = kProducers * kEach;
    std::vector<std::thread> threads;
    for (int p = 0; p < kProducers; ++p) {
        threads.emplace_back([&, p] {
            for (int i = 0; i < kEach; ++i) {
                for (uint32_t partition = 0; partition < 2; ++partition) {
                    produce("orders", partition, {make_record(i % 10 == 3 ? "bad" : "good", std::to_string(p))});
                }
            }
        });
    }
    std::atomic<uint64_t> dead{0};
    std::atomic<uint64_t> handled{0};
    for (uint32_t member = 0; member < 2; ++member) {
        threads.emplace_back([&, member] {
            const uint64_t connection = 100 + member;
            uint64_t offset = call(JoinGroupRequest{"g", "orders", member, 2}, connection).assignments.at(0).offset;
            while (offset < kPerPartition) {
                const auto part = call(fetch_from("orders", {{member, offset}}), connection).partitions.at(0);
                for (const Record& record : decode_records(part.records)) {
                    ASSERT_EQ(record.offset, offset);
                    while (record.value == "bad") {
                        if (call(NackRequest{"g", "orders", member, offset, "bad"}, connection).dead_lettered) {
                            ++dead;
                            break;
                        }
                    }
                    ++handled;
                    ++offset;
                }
                call(CommitRequest{"g", "orders", member, offset}, connection);
                call(DescribeGroupRequest{"g", "orders"}, connection);
            }
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(handled, 2 * kPerPartition);
    EXPECT_EQ(dead, 2u * kProducers * kEach / 10);
    uint64_t saved = 0;
    for (uint32_t p = 0; p < 2; ++p) saved += call(ListOffsetsRequest{"orders.dlq", p}).end_offset;
    EXPECT_EQ(saved, dead);
    for (const auto& p : call(DescribeGroupRequest{"g", "orders"}).partitions) EXPECT_EQ(p.lag(), 0u);
}

INSTANTIATE_TEST_SUITE_P(EveryFsyncMode, BrokerConcurrency,
                         testing::Values(FsyncMode::kAlways, FsyncMode::kInterval, FsyncMode::kNever),
                         [](const auto& mode) { return std::string(fsync_mode_name(mode.param)); });
