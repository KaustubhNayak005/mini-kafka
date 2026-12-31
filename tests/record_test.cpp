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
