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

// What a leader could send: one record for each of the offsets.
std::string fetched(const std::vector<uint64_t>& offsets) {
    std::string out;
    for (const uint64_t offset : offsets) {
        Record record = sample();
        record.offset = offset;
        encode_record(out, record);
    }
    return out;
}

void expect_good(const GoodStart& good, uint64_t records, size_t bytes) {
    EXPECT_EQ(good.records, records);
    EXPECT_EQ(good.bytes, bytes);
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

// The checks of a follower before it saves what the leader sent. `size` is the
// size of one record in all of these.

TEST(GoodStart, TakesEverythingIfEverythingIsGood) {
    const size_t size = encoded(sample()).size();
    expect_good(good_start(fetched({42, 43, 44}), 42), 3, 3 * size);
    expect_good(good_start(fetched({0}), 0), 1, size);
}

TEST(GoodStart, NothingFetchedIsNotAnError) {
    expect_good(good_start("", 42), 0, 0);
}

// The leader stops at a size limit, not at the end of a record.
TEST(GoodStart, LeavesACutOffRecordForTheNextTime) {
    const size_t size = encoded(sample()).size();
    const std::string bytes = fetched({42, 43, 44});
    for (size_t cut = size; cut <= bytes.size(); ++cut) {
        SCOPED_TRACE("cut to " + std::to_string(cut));
        expect_good(good_start(std::string_view(bytes).substr(0, cut), 42), cut / size, cut / size * size);
    }
}

// The leader always sends one whole record. With less than that, asking again
// would go on for ever.
TEST(GoodStart, RefusesIfNotEvenTheFirstRecordIsComplete) {
    const std::string bytes = fetched({42});
    for (size_t cut = 1; cut < bytes.size(); ++cut) {
        EXPECT_EQ(error_of([&] { good_start(std::string_view(bytes).substr(0, cut), 42); }), ErrorCode::kCorruptData)
            << "cut to " << cut;
    }
}

TEST(GoodStart, StopsBeforeDamageWhereverItIs) {
    const size_t size = encoded(sample()).size();
    const std::string good = fetched({42, 43, 44});
    for (size_t bit = 0; bit < good.size() * 8; ++bit) {
        SCOPED_TRACE("bit " + std::to_string(bit));
        std::string bad = good;
        bad[bit / 8] = static_cast<char>(bad[bit / 8] ^ (1 << (bit % 8)));
        const size_t before = bit / 8 / size;  // whole records in front of the damage
        if (before == 0) {
            EXPECT_EQ(error_of([&] { good_start(bad, 42); }), ErrorCode::kCorruptData);
        } else {
            expect_good(good_start(bad, 42), before, before * size);
        }
    }
}

// Every record here is undamaged. Only the numbers are wrong.
TEST(GoodStart, StopsWhereTheNumbersDoNotContinue) {
    const size_t size = encoded(sample()).size();
    expect_good(good_start(fetched({42, 43, 45}), 42), 2, 2 * size);  // 44 is missing
    expect_good(good_start(fetched({42, 42}), 42), 1, size);          // the same one twice
    expect_good(good_start(fetched({42, 41}), 42), 1, size);          // backwards
}

TEST(GoodStart, RefusesIfAlreadyTheFirstNumberIsWrong) {
    for (const uint64_t first : {0u, 41u, 43u, 1000u}) {
        EXPECT_EQ(error_of([&] { good_start(fetched({first, first + 1}), 42); }), ErrorCode::kCorruptData) << first;
    }
}
