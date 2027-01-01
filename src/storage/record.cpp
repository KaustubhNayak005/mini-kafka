#include "storage/record.h"

#include <limits>

#include "common/bytes.h"
#include "common/crc32c.h"

namespace mk {
namespace {

uint32_t record_checksum(std::string_view length_bytes, std::string_view body) {
    return crc32c(body, crc32c(length_bytes));
}

}  // namespace

void encode_record(std::string& out, const Record& record) {
    if (record.headers.size() > std::numeric_limits<uint16_t>::max()) {
        throw Error(ErrorCode::kInvalidArgument, "too many headers");
    }
    for (const Header& header : record.headers) {
        if (header.name.size() > std::numeric_limits<uint16_t>::max()) {
            throw Error(ErrorCode::kInvalidArgument, "header name is too long");
        }
    }

    const size_t start = out.size();
    ByteWriter w(std::move(out));
    w.num<uint32_t>(0);  // length, filled in below
    w.num<uint32_t>(0);  // checksum, filled in below
    w.num(record.offset);
    w.num(record.timestamp_ms);
    w.bytes(record.key);
    w.bytes(record.value);
    w.num(static_cast<uint16_t>(record.headers.size()));
    for (const Header& header : record.headers) {
        w.str(header.name);
        w.bytes(header.value);
    }

    const size_t body_size = w.size() - start - kRecordPrefix;
    if (body_size > kMaxRecordBody) {
        out = w.take();
        out.resize(start);
        throw Error(ErrorCode::kMessageTooLarge, "record is larger than 64 MiB");
    }
    w.patch(start, static_cast<uint32_t>(body_size));
    const std::string_view bytes = std::string_view(w.view()).substr(start);
    w.patch(start + 4, record_checksum(bytes.substr(0, 4), bytes.substr(kRecordPrefix)));
    out = w.take();
}

RecordCheck check_record(std::string_view buffer) {
    RecordCheck check;
    if (buffer.size() < kRecordPrefix) return check;

    const auto body_size = load_le<uint32_t>(buffer.data());
    if (body_size < kMinRecordBody || body_size > kMaxRecordBody) {
        check.status = RecordStatus::kCorrupt;
        return check;
    }
    check.size = kRecordPrefix + body_size;
    if (buffer.size() < check.size) return check;

    const std::string_view body = buffer.substr(kRecordPrefix, body_size);
    const auto expected = load_le<uint32_t>(buffer.data() + 4);
    if (record_checksum(buffer.substr(0, 4), body) != expected) {
        check.status = RecordStatus::kCorrupt;
        return check;
    }
    check.offset = load_le<uint64_t>(body.data());
    check.status = RecordStatus::kOk;
    return check;
}

Record decode_record(std::string_view buffer) {
    ByteReader prefix(buffer);
    const auto body_size = prefix.num<uint32_t>();
    prefix.num<uint32_t>();  // checksum, already verified
    ByteReader r(prefix.raw(body_size));

    Record record;
    record.offset = r.num<uint64_t>();
    record.timestamp_ms = r.num<int64_t>();
    record.key = r.bytes();
    record.value = r.bytes();
    const auto header_count = r.num<uint16_t>();
    record.headers.reserve(header_count);
    for (uint16_t i = 0; i < header_count; ++i) {
        const std::string_view name = r.str();
        const std::string_view value = r.bytes();
        record.headers.push_back({std::string(name), std::string(value)});
    }
    r.expect_end();
    return record;
}

std::vector<Record> decode_records(std::string_view buffer) {
    std::vector<Record> records;
    while (!buffer.empty()) {
        const RecordCheck check = check_record(buffer);
        if (check.status == RecordStatus::kIncomplete) break;
        if (check.status == RecordStatus::kCorrupt) {
            throw Error(ErrorCode::kCorruptData, "record failed its checksum");
        }
        records.push_back(decode_record(buffer.substr(0, check.size)));
        buffer.remove_prefix(check.size);
    }
    return records;
}

GoodStart good_start(std::string_view fetched, uint64_t next_offset) {
    GoodStart good;
    while (good.bytes < fetched.size()) {
        const RecordCheck check = check_record(fetched.substr(good.bytes));
        const uint64_t expected = next_offset + good.records;
        const bool intact = check.status == RecordStatus::kOk;
        if (intact && check.offset == expected) {
            good.bytes += check.size;
            ++good.records;
            continue;
        }
        if (good.records > 0) break;
        throw Error(ErrorCode::kCorruptData, intact ? "expected the record with offset " + std::to_string(expected) +
                                                          " but got " + std::to_string(check.offset)
                                                    : "the first record is cut off or damaged");
    }
    return good;
}

}  // namespace mk
