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
