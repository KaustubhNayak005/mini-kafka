#include "storage/record.h"

#include <random>

#include "common/bytes.h"
#include "common/crc32c.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;

namespace {

Record sample() {
    Record record = make_record("two cheese pizzas", "customer-7");
    record.offset = 42;
    record.timestamp_ms = 1'700'000'000'123;
    record.headers = {{"source", "web"}, {"empty", ""}};
    return record;
}

std::string encoded(const Record& record) {
    std::string out;
    encode_record(out, record);
    return out;
}

}  // namespace

TEST(Record, RoundTrip) {
    const std::string bytes = encoded(sample());
    const RecordCheck check = check_record(bytes);
    EXPECT_EQ(check.status, RecordStatus::kOk);
    EXPECT_EQ(check.size, bytes.size());
    EXPECT_EQ(check.offset, 42u);
    EXPECT_EQ(decode_record(bytes), sample());
}

TEST(Record, EmptyAndBinaryValuesSurvive) {
    EXPECT_EQ(decode_record(encoded(Record{})), Record{});
    Record binary;
    for (int i = 0; i < 256; ++i) binary.value += static_cast<char>(i);
    binary.key = std::string("a\0\nb", 4);
    EXPECT_EQ(decode_record(encoded(binary)), binary);
}

TEST(Record, EncodingAppendsToWhatIsThere) {
    std::string out = "prefix";
    encode_record(out, sample());
    EXPECT_EQ(out.substr(0, 6), "prefix");
    EXPECT_EQ(decode_record(std::string_view(out).substr(6)), sample());
}

TEST(Record, RefusedRecordsLeaveWhatIsThereAlone) {
    Record long_name = make_record("v");
    long_name.headers = {{std::string(70'000, 'n'), "x"}};
    Record many_headers = make_record("v");
    many_headers.headers.resize(70'000);
    Record too_large = make_record(std::string(65 * 1024 * 1024, 'v'));
    for (const Record* record : {&long_name, &many_headers, &too_large}) {
        std::string out = "before";
        EXPECT_NE(error_of([&] { encode_record(out, *record); }), ErrorCode::kNone);
        EXPECT_EQ(out, "before");
    }
}

TEST(Record, EveryPossibleCutIsIncomplete) {
    const std::string bytes = encoded(sample());
    for (size_t size = 0; size < bytes.size(); ++size) {
        EXPECT_EQ(check_record(std::string_view(bytes).substr(0, size)).status, RecordStatus::kIncomplete)
            << "cut to " << size;
    }
}

// The reason checksums exist: hello must never quietly become jello.
TEST(Record, EverySingleBitFlipIsNoticed) {
    const std::string good = encoded(sample());
    for (size_t bit = 0; bit < good.size() * 8; ++bit) {
        std::string bad = good;
        bad[bit / 8] = static_cast<char>(bad[bit / 8] ^ (1 << (bit % 8)));
        EXPECT_NE(check_record(bad).status, RecordStatus::kOk) << "bit " << bit;
    }
}

TEST(Record, ImpossibleLengthsAreCorruptNotHugeAllocations) {
    for (const uint32_t length : {0u, 1u, kMinRecordBody - 1, kMaxRecordBody + 1, 0xFFFFFFFFu}) {
        std::string bytes(64, '\0');
        store_le(bytes.data(), length);
        EXPECT_EQ(check_record(bytes).status, RecordStatus::kCorrupt) << length;
    }
}

TEST(Record, AFileOfZerosIsNotARecord) {
    EXPECT_EQ(check_record(std::string(4096, '\0')).status, RecordStatus::kCorrupt);
}

TEST(Record, ValidChecksumOverNonsenseIsRefusedByTheDecoder) {
    // A key size that points far outside the record, with a matching checksum.
    std::string bytes = encoded(sample());
    store_le(bytes.data() + kRecordPrefix + 16, uint32_t{0xFFFFFF});
    const uint32_t crc = crc32c(std::string_view(bytes).substr(kRecordPrefix), crc32c(bytes.substr(0, 4)));
    store_le(bytes.data() + 4, crc);
    ASSERT_EQ(check_record(bytes).status, RecordStatus::kOk);
    EXPECT_EQ(error_of([&] { decode_record(bytes); }), ErrorCode::kMalformedRequest);
}

TEST(Record, DecodeManyDropsAPartialTailButNotDamage) {
    std::string bytes;
    for (int i = 0; i < 3; ++i) encode_record(bytes, sample());
    EXPECT_EQ(decode_records(bytes).size(), 3u);
    EXPECT_EQ(decode_records(std::string_view(bytes).substr(0, bytes.size() - 1)).size(), 2u);
    EXPECT_TRUE(decode_records("").empty());

    bytes[bytes.size() - 1] ^= 1;
    EXPECT_EQ(error_of([&] { decode_records(bytes); }), ErrorCode::kCorruptData);
}

TEST(Record, RandomBytesNeverCrash) {
    std::mt19937 random(99);
    for (int round = 0; round < 20'000; ++round) {
        std::string noise(random() % 200, '\0');
        for (char& c : noise) c = static_cast<char>(random());
        EXPECT_NE(check_record(noise).status, RecordStatus::kOk);
    }
}
