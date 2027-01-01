#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/bytes.h"
#include "common/error.h"
#include "storage/record.h"

// The messages clients and the broker exchange. docs/PROTOCOL.md describes the
// bytes. Both sides use this file, so they cannot drift apart.
namespace mk::protocol {

inline constexpr uint8_t kVersion = 1;

// Part of the wire format: never reuse or renumber.
enum class Api : uint8_t {
    kPing = 0,
    kCreateTopic = 1,
    kListTopics = 2,
    kDescribeTopic = 3,
    kProduce = 4,
    kFetch = 5,
    kListOffsets = 6,
    kJoinGroup = 7,
    kCommit = 8,
    kNack = 9,
    kDescribeGroup = 10,
};

struct RequestHeader {
    uint8_t version = kVersion;
    Api api = Api::kPing;
    uint32_t correlation_id = 0;  // echoed in the response
    static RequestHeader decode(ByteReader& r);
};
inline constexpr size_t kRequestHeaderSize = 6;

struct ResponseHeader {
    uint32_t correlation_id = 0;
    ErrorCode error = ErrorCode::kNone;
    void encode(ByteWriter& w) const;
    static ResponseHeader decode(ByteReader& r);
};
inline constexpr size_t kResponseHeaderSize = 6;

struct Empty {
    void encode(ByteWriter&) const {}
    static Empty decode(ByteReader&) { return {}; }
};

struct PingRequest : Empty {
    static constexpr Api kApi = Api::kPing;
    using Response = Empty;
    static PingRequest decode(ByteReader&) { return {}; }
};

struct TopicConfig {
    uint32_t partitions = 1;
    uint32_t max_attempts = 5;         // then the message is dead-lettered; 0 means retry for ever
    uint32_t retry_backoff_ms = 1000;  // doubles after each failure
    bool operator==(const TopicConfig&) const = default;
};

struct TopicInfo {
    std::string name;
    TopicConfig config;
    void encode(ByteWriter& w) const;
    static TopicInfo decode(ByteReader& r);
};

struct CreateTopicRequest : TopicInfo {
    static constexpr Api kApi = Api::kCreateTopic;
    using Response = Empty;
    static CreateTopicRequest decode(ByteReader& r) { return {TopicInfo::decode(r)}; }
};

struct TopicList {
    std::vector<TopicInfo> topics;
    void encode(ByteWriter& w) const;
    static TopicList decode(ByteReader& r);
};

struct ListTopicsRequest {
    static constexpr Api kApi = Api::kListTopics;
    using Response = TopicList;
    uint64_t follower = 0;  // the follower that asks; 0 for everybody else, and then it is not sent
    void encode(ByteWriter& w) const;
    static ListTopicsRequest decode(ByteReader& r);
};

struct DescribeTopicRequest {
    static constexpr Api kApi = Api::kDescribeTopic;
    using Response = TopicInfo;
    std::string topic;
    void encode(ByteWriter& w) const;
    static DescribeTopicRequest decode(ByteReader& r);
};

struct ProduceResponse {
    uint64_t base_offset = 0;  // the first record's; the rest follow in order
    void encode(ByteWriter& w) const;
    static ProduceResponse decode(ByteReader& r);
};

struct ProduceRequest {
    static constexpr Api kApi = Api::kProduce;
    using Response = ProduceResponse;
    std::string topic;
    uint32_t partition = 0;
    std::vector<Record> records;  // offsets are ignored; the broker assigns them
    void encode(ByteWriter& w) const;
    static ProduceRequest decode(ByteReader& r);
};

struct FetchedPartition {
    uint32_t partition = 0;
    ErrorCode error = ErrorCode::kNone;
    uint64_t start_offset = 0;
    uint64_t end_offset = 0;
    std::string records;  // encoded; pass to decode_records()

    // Everything except the record bytes, which the broker sends straight
    // from the file with sendfile().
    void encode_without_records(ByteWriter& w, uint32_t records_size) const;
    static FetchedPartition decode(ByteReader& r);
};

struct FetchResponse {
    std::vector<FetchedPartition> partitions;
    static FetchResponse decode(ByteReader& r);
};

struct FetchRequest {
    static constexpr Api kApi = Api::kFetch;
    using Response = FetchResponse;
    struct Position {
        uint32_t partition = 0;
        uint64_t offset = 0;
        uint32_t checksum = 0;  // followers only: of their record before `offset`, 0 if there is none
    };
    std::string topic;
    uint32_t max_wait_ms = 0;  // if there is nothing yet, wait this long for a message
    uint32_t max_bytes = 0;    // per partition; at least one record is always sent
    std::vector<Position> positions;
    // The follower that asks, which means "I have saved everything before these
    // offsets". 0 for consumers; then neither this nor the checksums are sent.
    uint64_t follower = 0;
    void encode(ByteWriter& w) const;
    static FetchRequest decode(ByteReader& r);
};

struct ListOffsetsResponse {
    uint64_t start_offset = 0;
    uint64_t end_offset = 0;
    void encode(ByteWriter& w) const;
    static ListOffsetsResponse decode(ByteReader& r);
};

struct ListOffsetsRequest {
    static constexpr Api kApi = Api::kListOffsets;
    using Response = ListOffsetsResponse;
    std::string topic;
    uint32_t partition = 0;
    void encode(ByteWriter& w) const;
    static ListOffsetsRequest decode(ByteReader& r);
};

struct JoinGroupResponse {
    struct Assignment {
        uint32_t partition = 0;
        uint64_t offset = 0;    // where to continue
        uint32_t attempts = 0;  // how often the message there has failed already
    };
    std::vector<Assignment> assignments;
    void encode(ByteWriter& w) const;
    static JoinGroupResponse decode(ByteReader& r);
};

// "I am consumer `member_index` of `member_count`." The broker gives it every
// partition p where p % member_count == member_index, until it disconnects.
struct JoinGroupRequest {
    static constexpr Api kApi = Api::kJoinGroup;
    using Response = JoinGroupResponse;
    std::string group;
    std::string topic;
    uint32_t member_index = 0;
    uint32_t member_count = 1;
    void encode(ByteWriter& w) const;
    static JoinGroupRequest decode(ByteReader& r);
};

// "Everything before `offset` is done."
struct CommitRequest {
    static constexpr Api kApi = Api::kCommit;
    using Response = Empty;
    std::string group;
    std::string topic;
    uint32_t partition = 0;
    uint64_t offset = 0;
    void encode(ByteWriter& w) const;
    static CommitRequest decode(ByteReader& r);
};

struct NackResponse {
    uint32_t attempts = 0;          // failures so far, including this one
    bool dead_lettered = false;     // true: given up, continue with the next message
    uint32_t retry_after_ms = 0;    // false: try the same message again after this long
    std::string dead_letter_topic;  // set when dead_lettered
    void encode(ByteWriter& w) const;
    static NackResponse decode(ByteReader& r);
};

// "Everything before `offset` is done, but this message failed."
struct NackRequest {
    static constexpr Api kApi = Api::kNack;
    using Response = NackResponse;
    std::string group;
    std::string topic;
    uint32_t partition = 0;
    uint64_t offset = 0;
    std::string reason;
    void encode(ByteWriter& w) const;
    static NackRequest decode(ByteReader& r);
};

struct DescribeGroupResponse {
    struct Partition {
        uint32_t partition = 0;
        std::optional<uint64_t> committed;  // empty if the group never committed here
        uint32_t attempts = 0;
        uint64_t start_offset = 0;
        uint64_t end_offset = 0;
        bool owned = false;  // a consumer is connected
        uint64_t lag() const;
    };
    std::vector<Partition> partitions;
    void encode(ByteWriter& w) const;
    static DescribeGroupResponse decode(ByteReader& r);
};

struct DescribeGroupRequest {
    static constexpr Api kApi = Api::kDescribeGroup;
    using Response = DescribeGroupResponse;
    std::string group;
    std::string topic;
    void encode(ByteWriter& w) const;
    static DescribeGroupRequest decode(ByteReader& r);
};

// Whole frames, starting with the 4-byte size that TCP needs to split them.
void finish_frame(ByteWriter& w);

template <typename Request>
std::string request_frame(uint32_t correlation_id, const Request& request) {
    ByteWriter w;
    w.num<uint32_t>(0);
    w.num(kVersion);
    w.num(static_cast<uint8_t>(Request::kApi));
    w.num(correlation_id);
    request.encode(w);
    finish_frame(w);
    return w.take();
}

template <typename Response>
std::string response_frame(uint32_t correlation_id, const Response& response) {
    ByteWriter w;
    w.num<uint32_t>(0);
    ResponseHeader{correlation_id, ErrorCode::kNone}.encode(w);
    response.encode(w);
    finish_frame(w);
    return w.take();
}

std::string error_frame(uint32_t correlation_id, ErrorCode code, std::string_view message);

}  // namespace mk::protocol
