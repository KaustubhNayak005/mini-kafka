#pragma once

#include <cstdint>
#include <string_view>

namespace mk {

// CRC32C (Castagnoli), the checksum used by Kafka, iSCSI and ext4. Pass the
// result of an earlier call as `previous` to continue over more data.
uint32_t crc32c(std::string_view data, uint32_t previous = 0);

// The portable version. crc32c() uses the CPU instruction when there is one;
// this is exposed so tests can check that both give the same answer.
uint32_t crc32c_portable(std::string_view data, uint32_t previous = 0);

}  // namespace mk
