#include "protocol/messages.h"

#include <algorithm>
#include <limits>

namespace mk::protocol {
namespace {

template <typename Item, typename EncodeItem>
void encode_list(ByteWriter& w, const std::vector<Item>& items, EncodeItem&& encode_item) {
    w.num(static_cast<uint32_t>(items.size()));
    for (const Item& item : items) encode_item(item);
}

// The count comes from the network, so nothing is reserved up front: a false
// count runs out of input and throws instead of allocating gigabytes.
template <typename Item, typename DecodeItem>
std::vector<Item> decode_list(ByteReader& r, DecodeItem&& decode_item) {
    std::vector<Item> items;
    const auto count = r.num<uint32_t>();
    for (uint32_t i = 0; i < count; ++i) items.push_back(decode_item());
    return items;
}

// The optional end of some requests. Clients that know nothing of followers
// stop before it.
uint64_t decode_follower(ByteReader& r) {
    if (r.remaining() == 0) return 0;
    const auto follower = r.num<uint64_t>();
    if (follower == 0) throw Error(ErrorCode::kMalformedRequest, "0 is not the number of a follower");
    return follower;
}

}  // namespace

RequestHeader RequestHeader::decode(ByteReader& r) {
    RequestHeader h;
    h.version = r.num<uint8_t>();
    h.api = static_cast<Api>(r.num<uint8_t>());
    h.correlation_id = r.num<uint32_t>();
    return h;
}

void ResponseHeader::encode(ByteWriter& w) const {
    w.num(correlation_id);
    w.num(static_cast<uint16_t>(error));
}

ResponseHeader ResponseHeader::decode(ByteReader& r) {
    ResponseHeader h;
    h.correlation_id = r.num<uint32_t>();
    h.error = static_cast<ErrorCode>(r.num<uint16_t>());
    return h;
}

void TopicInfo::encode(ByteWriter& w) const {
    w.str(name);
    w.num(config.partitions);
    w.num(config.max_attempts);
    w.num(config.retry_backoff_ms);
}

TopicInfo TopicInfo::decode(ByteReader& r) {
    TopicInfo t;
    t.name = r.str();
    t.config.partitions = r.num<uint32_t>();
    t.config.max_attempts = r.num<uint32_t>();
    t.config.retry_backoff_ms = r.num<uint32_t>();
    return t;
}

void TopicList::encode(ByteWriter& w) const {
    encode_list(w, topics, [&](const TopicInfo& t) { t.encode(w); });
}

TopicList TopicList::decode(ByteReader& r) {
    return {decode_list<TopicInfo>(r, [&] { return TopicInfo::decode(r); })};
}

void ListTopicsRequest::encode(ByteWriter& w) const {
    if (follower != 0) w.num(follower);
}

ListTopicsRequest ListTopicsRequest::decode(ByteReader& r) {
    return {decode_follower(r)};
}

void DescribeTopicRequest::encode(ByteWriter& w) const {
    w.str(topic);
}

DescribeTopicRequest DescribeTopicRequest::decode(ByteReader& r) {
    return {std::string(r.str())};
}

void ProduceResponse::encode(ByteWriter& w) const {
    w.num(base_offset);
}

ProduceResponse ProduceResponse::decode(ByteReader& r) {
    return {r.num<uint64_t>()};
}

void ProduceRequest::encode(ByteWriter& w) const {
    w.str(topic);
    w.num(partition);
    encode_list(w, records, [&](const Record& record) {
        w.num(record.timestamp_ms);
        w.bytes(record.key);
        w.bytes(record.value);
        if (record.headers.size() > std::numeric_limits<uint16_t>::max()) {
            throw Error(ErrorCode::kInvalidArgument, "too many headers");
        }
        w.num(static_cast<uint16_t>(record.headers.size()));
        for (const Header& header : record.headers) {
            w.str(header.name);
            w.bytes(header.value);
        }
    });
}

ProduceRequest ProduceRequest::decode(ByteReader& r) {
    ProduceRequest q;
    q.topic = r.str();
    q.partition = r.num<uint32_t>();
    q.records = decode_list<Record>(r, [&] {
        Record record;
        record.timestamp_ms = r.num<int64_t>();
        record.key = r.bytes();
        record.value = r.bytes();
        const auto header_count = r.num<uint16_t>();
        for (uint16_t i = 0; i < header_count; ++i) {
            Header header;
            header.name = r.str();
            header.value = r.bytes();
            record.headers.push_back(std::move(header));
        }
        return record;
    });
    return q;
}

void FetchedPartition::encode_without_records(ByteWriter& w, uint32_t records_size) const {
    w.num(partition);
    w.num(static_cast<uint16_t>(error));
    w.num(start_offset);
    w.num(end_offset);
    w.num(records_size);
}

FetchedPartition FetchedPartition::decode(ByteReader& r) {
    FetchedPartition p;
    p.partition = r.num<uint32_t>();
    p.error = static_cast<ErrorCode>(r.num<uint16_t>());
    p.start_offset = r.num<uint64_t>();
    p.end_offset = r.num<uint64_t>();
    p.records = r.bytes();
    return p;
}

FetchResponse FetchResponse::decode(ByteReader& r) {
    return {decode_list<FetchedPartition>(r, [&] { return FetchedPartition::decode(r); })};
}

void FetchRequest::encode(ByteWriter& w) const {
    w.str(topic);
    w.num(max_wait_ms);
    w.num(max_bytes);
    encode_list(w, positions, [&](const Position& p) {
        w.num(p.partition);
        w.num(p.offset);
    });
    if (follower == 0) return;
    w.num(follower);
    encode_list(w, positions, [&](const Position& p) { w.num(p.checksum); });
}

FetchRequest FetchRequest::decode(ByteReader& r) {
    FetchRequest q;
    q.topic = r.str();
    q.max_wait_ms = r.num<uint32_t>();
    q.max_bytes = r.num<uint32_t>();
    q.positions = decode_list<Position>(r, [&] {
        Position p;
        p.partition = r.num<uint32_t>();
        p.offset = r.num<uint64_t>();
        return p;
    });
    q.follower = decode_follower(r);
    if (q.follower == 0) return q;
    const auto checksums = decode_list<uint32_t>(r, [&] { return r.num<uint32_t>(); });
    if (checksums.size() != q.positions.size()) {
        throw Error(ErrorCode::kMalformedRequest, "a follower must send one checksum for each position");
    }
    for (size_t i = 0; i < checksums.size(); ++i) q.positions[i].checksum = checksums[i];
    return q;
}

void ListOffsetsResponse::encode(ByteWriter& w) const {
    w.num(start_offset);
    w.num(end_offset);
}

ListOffsetsResponse ListOffsetsResponse::decode(ByteReader& r) {
    ListOffsetsResponse p;
    p.start_offset = r.num<uint64_t>();
    p.end_offset = r.num<uint64_t>();
    return p;
}

void ListOffsetsRequest::encode(ByteWriter& w) const {
    w.str(topic);
    w.num(partition);
}

ListOffsetsRequest ListOffsetsRequest::decode(ByteReader& r) {
    ListOffsetsRequest q;
    q.topic = r.str();
    q.partition = r.num<uint32_t>();
    return q;
}

void JoinGroupResponse::encode(ByteWriter& w) const {
    encode_list(w, assignments, [&](const Assignment& a) {
        w.num(a.partition);
        w.num(a.offset);
        w.num(a.attempts);
    });
}

JoinGroupResponse JoinGroupResponse::decode(ByteReader& r) {
    return {decode_list<Assignment>(r, [&] {
        Assignment a;
        a.partition = r.num<uint32_t>();
        a.offset = r.num<uint64_t>();
        a.attempts = r.num<uint32_t>();
        return a;
    })};
}

void JoinGroupRequest::encode(ByteWriter& w) const {
    w.str(group);
    w.str(topic);
    w.num(member_index);
    w.num(member_count);
}

JoinGroupRequest JoinGroupRequest::decode(ByteReader& r) {
    JoinGroupRequest q;
    q.group = r.str();
    q.topic = r.str();
    q.member_index = r.num<uint32_t>();
    q.member_count = r.num<uint32_t>();
    return q;
}

void CommitRequest::encode(ByteWriter& w) const {
    w.str(group);
    w.str(topic);
    w.num(partition);
    w.num(offset);
}

CommitRequest CommitRequest::decode(ByteReader& r) {
    CommitRequest q;
    q.group = r.str();
    q.topic = r.str();
    q.partition = r.num<uint32_t>();
    q.offset = r.num<uint64_t>();
    return q;
}

void NackResponse::encode(ByteWriter& w) const {
    w.num(attempts);
    w.num(static_cast<uint8_t>(dead_lettered));
    w.num(retry_after_ms);
    w.str(dead_letter_topic);
}

NackResponse NackResponse::decode(ByteReader& r) {
    NackResponse p;
    p.attempts = r.num<uint32_t>();
    p.dead_lettered = r.num<uint8_t>() != 0;
    p.retry_after_ms = r.num<uint32_t>();
    p.dead_letter_topic = r.str();
    return p;
}

void NackRequest::encode(ByteWriter& w) const {
    w.str(group);
    w.str(topic);
    w.num(partition);
    w.num(offset);
    w.bytes(reason);
}

NackRequest NackRequest::decode(ByteReader& r) {
    NackRequest q;
    q.group = r.str();
    q.topic = r.str();
    q.partition = r.num<uint32_t>();
    q.offset = r.num<uint64_t>();
    q.reason = r.bytes();
    return q;
}

uint64_t DescribeGroupResponse::Partition::lag() const {
    const uint64_t next = std::max(committed.value_or(start_offset), start_offset);
    return end_offset > next ? end_offset - next : 0;
}

void DescribeGroupResponse::encode(ByteWriter& w) const {
    encode_list(w, partitions, [&](const Partition& p) {
        w.num(p.partition);
        w.num(static_cast<uint8_t>(p.committed.has_value()));
        w.num(p.committed.value_or(0));
        w.num(p.attempts);
        w.num(p.start_offset);
        w.num(p.end_offset);
        w.num(static_cast<uint8_t>(p.owned));
    });
}

DescribeGroupResponse DescribeGroupResponse::decode(ByteReader& r) {
    return {decode_list<Partition>(r, [&] {
        Partition p;
        p.partition = r.num<uint32_t>();
        const bool has_committed = r.num<uint8_t>() != 0;
        const auto committed = r.num<uint64_t>();
        if (has_committed) p.committed = committed;
        p.attempts = r.num<uint32_t>();
        p.start_offset = r.num<uint64_t>();
        p.end_offset = r.num<uint64_t>();
        p.owned = r.num<uint8_t>() != 0;
        return p;
    })};
}

void DescribeGroupRequest::encode(ByteWriter& w) const {
    w.str(group);
    w.str(topic);
}

DescribeGroupRequest DescribeGroupRequest::decode(ByteReader& r) {
    DescribeGroupRequest q;
    q.group = r.str();
    q.topic = r.str();
    return q;
}

void finish_frame(ByteWriter& w) {
    const size_t size = w.size() - sizeof(uint32_t);
    if (size > std::numeric_limits<uint32_t>::max()) {
        throw Error(ErrorCode::kMessageTooLarge, "frame is larger than 4 GiB");
    }
    w.patch(0, static_cast<uint32_t>(size));
}

std::string error_frame(uint32_t correlation_id, ErrorCode code, std::string_view message) {
    ByteWriter w;
    w.num<uint32_t>(0);
    ResponseHeader{correlation_id, code}.encode(w);
    w.str(message.substr(0, 1000));
    finish_frame(w);
    return w.take();
}

}  // namespace mk::protocol
