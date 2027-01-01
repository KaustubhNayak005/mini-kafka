#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace mk {

struct Header {
    std::string name;
    std::string value;
    bool operator==(const Header&) const = default;
};

struct Record {
    uint64_t offset = 0;
    int64_t timestamp_ms = 0;  // 0 means "stamp it when it is saved"
    std::string key;           // empty means "no key"
    std::string value;
    std::vector<Header> headers;
    bool operator==(const Record&) const = default;
};

// How a record looks on disk, and on the wire when it is fetched:
//
//   length     4 bytes   size of everything after the checksum
//   checksum   4 bytes   CRC32C of the length and everything after the checksum
//   offset     8 bytes
//   timestamp  8 bytes
//   key        4-byte size + bytes
//   value      4-byte size + bytes
//   headers    2-byte count, then for each: 2-byte size + name, 4-byte size + value
inline constexpr size_t kRecordPrefix = 8;                     // length + checksum
inline constexpr size_t kRecordPeek = kRecordPrefix + 8;       // ... + offset
inline constexpr uint32_t kMinRecordBody = 8 + 8 + 4 + 4 + 2;  // an empty record
inline constexpr uint32_t kMaxRecordBody = 64 * 1024 * 1024;   // anything larger is damage

void encode_record(std::string& out, const Record& record);

enum class RecordStatus {
    kOk,
    kIncomplete,  // the bytes stop before the record does
    kCorrupt,     // the length is impossible or the checksum is wrong
};

struct RecordCheck {
    RecordStatus status = RecordStatus::kIncomplete;
    size_t size = 0;  // whole record including the prefix; 0 if not known yet
    uint64_t offset = 0;
};

// Checks the first record in `buffer` without copying it.
RecordCheck check_record(std::string_view buffer);

// Unpacks a record that check_record() accepted.
Record decode_record(std::string_view buffer);

// Splits fetched bytes into records. A record cut off at the very end is
// normal (the broker stops at a size limit) and is dropped. Damage throws.
std::vector<Record> decode_records(std::string_view buffer);

// The part of some fetched bytes that a follower may save.
struct GoodStart {
    size_t bytes = 0;
    uint64_t records = 0;
};

// What a follower checks before it saves what the leader sent. Counts how many
// records from the start of `fetched` are complete, undamaged and numbered
// next_offset, next_offset + 1, and so on. The first one that is not ends the
// good part, and the follower asks for it again. Throws kCorruptData if
// already the first record is bad, because then there is nothing to save.
GoodStart good_start(std::string_view fetched, uint64_t next_offset);

}  // namespace mk
