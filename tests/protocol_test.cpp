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
