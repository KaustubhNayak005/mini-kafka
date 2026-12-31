#include <fcntl.h>

#include <random>

#include "common/bytes.h"
#include "common/crc32c.h"
#include "common/file.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;

// Published test values (RFC 3720, appendix B.4).
TEST(Crc32c, MatchesPublishedValues) {
    EXPECT_EQ(crc32c("123456789"), 0xE3069283u);
    EXPECT_EQ(crc32c(std::string(32, '\0')), 0x8A9136AAu);
    EXPECT_EQ(crc32c(std::string(32, '\xFF')), 0x62A8AB43u);
    std::string rising;
    for (int i = 0; i < 32; ++i) rising += static_cast<char>(i);
    EXPECT_EQ(crc32c(rising), 0x46DD794Eu);
    EXPECT_EQ(crc32c(""), 0u);
}

TEST(Crc32c, PortableAndCpuVersionsAgree) {
    std::mt19937 random(7);
    for (size_t size = 0; size < 300; ++size) {
        std::string data(size, '\0');
        for (char& c : data) c = static_cast<char>(random());
        EXPECT_EQ(crc32c(data), crc32c_portable(data)) << "size " << size;
    }
}

TEST(Crc32c, CanBeComputedInPieces) {
    const std::string data = "the quick brown fox jumps over the lazy dog";
    for (size_t cut = 0; cut <= data.size(); ++cut) {
        EXPECT_EQ(crc32c(data.substr(cut), crc32c(data.substr(0, cut))), crc32c(data));
        EXPECT_EQ(crc32c_portable(data.substr(cut), crc32c_portable(data.substr(0, cut))), crc32c(data));
    }
}

TEST(Bytes, RoundTripsEveryKind) {
    ByteWriter w;
    w.num<uint8_t>(200);
    w.num<uint16_t>(60000);
    w.num<int32_t>(-5);
    w.num<uint64_t>(~uint64_t{0});
    w.str("name");
    w.bytes(std::string("a\0b", 3));
    w.raw("tail");

    ByteReader r(w.view());
    EXPECT_EQ(r.num<uint8_t>(), 200);
    EXPECT_EQ(r.num<uint16_t>(), 60000);
    EXPECT_EQ(r.num<int32_t>(), -5);
    EXPECT_EQ(r.num<uint64_t>(), ~uint64_t{0});
    EXPECT_EQ(r.str(), "name");
    EXPECT_EQ(r.bytes(), std::string_view("a\0b", 3));
    EXPECT_EQ(error_of([&] { r.expect_end(); }), ErrorCode::kMalformedRequest);
    EXPECT_EQ(r.raw(4), "tail");
    EXPECT_NO_THROW(r.expect_end());
}

TEST(Bytes, NumbersAreLittleEndian) {
    ByteWriter w;
    w.num<uint32_t>(300);
    EXPECT_EQ(w.view(), std::string("\x2C\x01\x00\x00", 4));
}

TEST(Bytes, ShortInputThrowsInsteadOfReadingPastTheEnd) {
    EXPECT_EQ(error_of([] { ByteReader("abc").num<uint32_t>(); }), ErrorCode::kMalformedRequest);
    // Claims 65535 bytes of text but has one.
    EXPECT_EQ(error_of([] { ByteReader(std::string_view("\xFF\xFFx", 3)).str(); }), ErrorCode::kMalformedRequest);
    EXPECT_EQ(error_of([] { ByteReader(std::string_view("\xFF\xFF\xFF\xFFx", 5)).bytes(); }),
              ErrorCode::kMalformedRequest);
}

TEST(Bytes, TextFieldTooLongIsRefused) {
    ByteWriter w;
    EXPECT_NO_THROW(w.str(std::string(65535, 'x')));
    EXPECT_EQ(error_of([&] { w.str(std::string(65536, 'x')); }), ErrorCode::kInvalidArgument);
}

TEST(File, AtomicWriteReplacesTheWholeFile) {
    const TempDir dir;
    const auto path = dir.path() / "state";
    write_file_atomically(path, "a longer first version");
    write_file_atomically(path, "second");
    EXPECT_EQ(read_file(path), "second");
    EXPECT_FALSE(std::filesystem::exists(dir.path() / "state.tmp"));
}

TEST(File, CopiesPartOfAFileInPieces) {
    const TempDir dir;
    std::string contents(5'000'000, '\0');
    for (size_t i = 0; i < contents.size(); ++i) contents[i] = static_cast<char>(i * i >> 7);
    write_file(dir.path() / "from", contents);
    const UniqueFd from = open_file(dir.path() / "from", O_RDONLY);
    for (const uint64_t size : {0u, 10u, 1u << 20, 4'000'000u}) {
        write_file_atomically(dir.path() / "to", FileSlice{nullptr, from.get(), 777, size});
        EXPECT_TRUE(read_file(dir.path() / "to") == contents.substr(777, size)) << size;
    }
}

TEST(File, UniqueFdMovesOwnership) {
    const TempDir dir;
    UniqueFd a = open_file(dir.path() / "f", O_RDWR | O_CREAT);
    const int number = a.get();
    UniqueFd b = std::move(a);
    EXPECT_FALSE(a.valid());  // NOLINT(bugprone-use-after-move): that is the point
    EXPECT_EQ(b.get(), number);
    b.reset();
    EXPECT_EQ(::fcntl(number, F_GETFD), -1);
}

TEST(File, MissingFileGivesAUsefulError) {
    try {
        open_file("/no/such/dir/file", O_RDONLY);
        FAIL() << "expected an error";
    } catch (const Error& e) {
        EXPECT_EQ(e.code(), ErrorCode::kStorage);
        EXPECT_THAT(e.what(), testing::HasSubstr("/no/such/dir/file"));
        EXPECT_THAT(e.what(), testing::HasSubstr("No such file"));
    }
}
