#include <random>

#include "protocol/messages.h"
#include "test_util.h"

using namespace mk;
using namespace mk::protocol;
using namespace mk::test;

namespace {

template <typename Message>
std::string encoded(const Message& message) {
    ByteWriter w;
    message.encode(w);
    return w.take();
}

// Encodes, decodes and encodes again. Equal bytes mean that nothing was lost.
template <typename Message>
Message round_trip(const Message& message) {
    const std::string bytes = encoded(message);
    ByteReader r(bytes);
    Message copy = Message::decode(r);
    EXPECT_NO_THROW(r.expect_end());
    EXPECT_EQ(encoded(copy), bytes);
    return copy;
}

// Every shorter version of a valid message must be refused, not misread.
template <typename Message>
void expect_every_cut_refused(const Message& message) {
    const std::string bytes = encoded(message);
    for (size_t size = 0; size < bytes.size(); ++size) {
        ByteReader r(std::string_view(bytes).substr(0, size));
        EXPECT_EQ(error_of([&] { Message::decode(r); }), ErrorCode::kMalformedRequest) << "cut to " << size;
    }
}

ProduceRequest sample_produce() {
    ProduceRequest q;
    q.topic = "orders";
    q.partition = 3;
    q.records = {make_record("one", "k"), make_record(std::string("\0\xFF", 2))};
    q.records[0].headers = {{"a", "1"}, {"b", ""}};
    q.records[1].timestamp_ms = 12345;
    return q;
}

NackRequest sample_nack() {
    NackRequest q;
    q.group = "billing";
    q.topic = "orders";
    q.partition = 1;
    q.offset = 99;
    q.reason = "card declined";
    return q;
}

}  // namespace

TEST(Protocol, TopicMessages) {
    CreateTopicRequest create;
    create.name = "orders";
    create.config = {8, 3, 250};
    const CreateTopicRequest copy = round_trip(create);
    EXPECT_EQ(copy.name, "orders");
    EXPECT_EQ(copy.config, create.config);

    TopicList list;
    list.topics = {{"a", {1, 2, 3}}, {"b", {4, 5, 6}}};
    EXPECT_EQ(round_trip(list).topics.at(1).config.retry_backoff_ms, 6u);
    EXPECT_EQ(round_trip(DescribeTopicRequest{"orders"}).topic, "orders");
}

TEST(Protocol, ProduceMessages) {
    const ProduceRequest copy = round_trip(sample_produce());
    EXPECT_EQ(copy.partition, 3u);
    EXPECT_EQ(copy.records, sample_produce().records);
    EXPECT_EQ(round_trip(ProduceResponse{1234}).base_offset, 1234u);
}

TEST(Protocol, FetchMessages) {
    FetchRequest q;
    q.topic = "orders";
    q.max_wait_ms = 500;
    q.max_bytes = 1000;
    q.positions = {{0, 5}, {2, 7}};
    EXPECT_EQ(round_trip(q).positions.at(1).offset, 7u);

    ByteWriter w;
    w.num<uint32_t>(1);
    FetchedPartition{2, ErrorCode::kNone, 1, 9, ""}.encode_without_records(w, 3);
    w.raw("abc");
    ByteReader r(w.view());
    const FetchResponse p = FetchResponse::decode(r);
    ASSERT_EQ(p.partitions.size(), 1u);
    EXPECT_EQ(p.partitions[0].end_offset, 9u);
    EXPECT_EQ(p.partitions[0].records, "abc");
}

// A follower adds something to the end of two requests. Without it they are the
// same bytes as before there were followers, so older clients still work.
TEST(Protocol, FollowersIntroduceThemselves) {
    FetchRequest consumer;
    consumer.topic = "orders";
    consumer.positions = {{0, 5}, {2, 7}};
    FetchRequest follower = consumer;
    follower.follower = 0x1122334455667788;
    follower.positions[0].checksum = 11;
    follower.positions[1].checksum = 22;

    const FetchRequest copy = round_trip(follower);
    EXPECT_EQ(copy.follower, follower.follower);
    EXPECT_EQ(copy.positions.at(1).offset, 7u);
    EXPECT_EQ(copy.positions.at(1).checksum, 22u);
    EXPECT_EQ(round_trip(consumer).follower, 0u);
    EXPECT_EQ(encoded(follower).substr(0, encoded(consumer).size()), encoded(consumer));
    EXPECT_EQ(encoded(follower).size(), encoded(consumer).size() + 8 + 4 + 2 * 4);

    EXPECT_EQ(round_trip(ListTopicsRequest{77}).follower, 77u);
    EXPECT_EQ(encoded(ListTopicsRequest{}), "");

    // Cut at any other place than between the two parts, it makes no sense.
    const std::string bytes = encoded(follower);
    for (size_t size = encoded(consumer).size() + 1; size < bytes.size(); ++size) {
        ByteReader r(std::string_view(bytes).substr(0, size));
        EXPECT_EQ(error_of([&] { FetchRequest::decode(r); }), ErrorCode::kMalformedRequest) << "cut to " << size;
    }
}

TEST(Protocol, AFollowerMustSendOneChecksumPerPosition) {
    FetchRequest q;
    q.topic = "orders";
    q.positions = {{0, 5}, {2, 7}};
    for (const uint32_t count : {0u, 1u, 3u}) {
        ByteWriter w(encoded(q));
        w.num<uint64_t>(9);
        w.num(count);
        for (uint32_t i = 0; i < count; ++i) w.num<uint32_t>(0);
        ByteReader r(w.view());
        EXPECT_EQ(error_of([&] { FetchRequest::decode(r); }), ErrorCode::kMalformedRequest) << count;
    }
    ByteWriter zero(encoded(q));
    zero.num<uint64_t>(0);
    zero.num<uint32_t>(2);
    zero.num<uint64_t>(0);
    ByteReader r(zero.view());
    EXPECT_EQ(error_of([&] { FetchRequest::decode(r); }), ErrorCode::kMalformedRequest);
}

TEST(Protocol, GroupMessages) {
    JoinGroupRequest join;
    join.group = "billing";
    join.topic = "orders";
    join.member_index = 1;
    join.member_count = 3;
    EXPECT_EQ(round_trip(join).member_count, 3u);

    JoinGroupResponse joined;
    joined.assignments = {{1, 10, 0}, {4, 20, 2}};
    EXPECT_EQ(round_trip(joined).assignments.at(1).attempts, 2u);

    CommitRequest commit;
    commit.group = "billing";
    commit.topic = "orders";
    commit.offset = 77;
    EXPECT_EQ(round_trip(commit).offset, 77u);

    EXPECT_EQ(round_trip(sample_nack()).reason, "card declined");
    NackResponse nacked;
    nacked.attempts = 5;
    nacked.dead_lettered = true;
    nacked.dead_letter_topic = "orders.dlq";
    EXPECT_TRUE(round_trip(nacked).dead_lettered);
    EXPECT_EQ(round_trip(ListOffsetsResponse{3, 8}).end_offset, 8u);
}

TEST(Protocol, GroupLag) {
    DescribeGroupResponse d;
    DescribeGroupResponse::Partition p;
    p.start_offset = 10;
    p.end_offset = 25;
    EXPECT_EQ(p.lag(), 15u);  // never committed: everything is still to do
    p.committed = 20;
    EXPECT_EQ(p.lag(), 5u);
    p.committed = 3;  // retention deleted messages it had not read
    EXPECT_EQ(p.lag(), 15u);
    p.committed = 25;
    EXPECT_EQ(p.lag(), 0u);
    d.partitions = {p, {}};
    const DescribeGroupResponse copy = round_trip(d);
    EXPECT_EQ(copy.partitions.at(0).committed, 25u);
    EXPECT_FALSE(copy.partitions.at(1).committed.has_value());
}

TEST(Protocol, CutMessagesAreRefused) {
    expect_every_cut_refused(sample_produce());
    expect_every_cut_refused(sample_nack());
    expect_every_cut_refused(TopicInfo{"orders", {}});
    FetchRequest fetch;
    fetch.topic = "t";
    fetch.positions = {{0, 5}, {2, 7}};
    expect_every_cut_refused(fetch);
}

TEST(Protocol, FalseCountsDoNotAllocateGigabytes) {
    ByteWriter w;
    w.str("orders");
    w.num<uint32_t>(0);
    w.num<uint32_t>(0xFFFFFFFF);  // "four billion records follow"
    ByteReader r(w.view());
    EXPECT_EQ(error_of([&] { ProduceRequest::decode(r); }), ErrorCode::kMalformedRequest);
}

TEST(Protocol, Frames) {
    const std::string frame = request_frame(7, sample_nack());
    ByteReader r(frame);
    EXPECT_EQ(r.num<uint32_t>(), frame.size() - 4);
    const RequestHeader header = RequestHeader::decode(r);
    EXPECT_EQ(header.version, kVersion);
    EXPECT_EQ(header.api, Api::kNack);
    EXPECT_EQ(header.correlation_id, 7u);
    EXPECT_EQ(NackRequest::decode(r).offset, 99u);

    const std::string failure = error_frame(8, ErrorCode::kUnknownTopic, std::string(5000, 'x'));
    ByteReader f(failure);
    EXPECT_EQ(f.num<uint32_t>(), failure.size() - 4);
    const ResponseHeader response = ResponseHeader::decode(f);
    EXPECT_EQ(response.correlation_id, 8u);
    EXPECT_EQ(response.error, ErrorCode::kUnknownTopic);
    EXPECT_EQ(f.str().size(), 1000u);
}

// Whatever arrives, a decoder either succeeds or throws our own error.
TEST(Protocol, RandomBytesNeverCrashAnyDecoder) {
    std::mt19937 random(5);
    const auto attempt = [](std::string_view bytes, auto decode) {
        ByteReader r(bytes);
        try {
            decode(r);
        } catch (const Error& e) {
            EXPECT_EQ(e.code(), ErrorCode::kMalformedRequest);
        }
    };
    for (int round = 0; round < 20'000; ++round) {
        std::string bytes = round % 2 ? encoded(sample_produce()) : std::string(random() % 80, '\0');
        for (int change = 0; change < (round % 2 ? 3 : 80) && !bytes.empty(); ++change) {
            bytes[random() % bytes.size()] = static_cast<char>(random());
        }
        attempt(bytes, [](ByteReader& r) { ProduceRequest::decode(r); });
        attempt(bytes, [](ByteReader& r) { FetchRequest::decode(r); });
        attempt(bytes, [](ByteReader& r) { ListTopicsRequest::decode(r); });
        attempt(bytes, [](ByteReader& r) { FetchResponse::decode(r); });
        attempt(bytes, [](ByteReader& r) { TopicList::decode(r); });
        attempt(bytes, [](ByteReader& r) { JoinGroupResponse::decode(r); });
        attempt(bytes, [](ByteReader& r) { NackRequest::decode(r); });
        attempt(bytes, [](ByteReader& r) { DescribeGroupResponse::decode(r); });
    }
}
