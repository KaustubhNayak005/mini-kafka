#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

namespace mk {

// Every failure the broker can report to a client. The numbers are part of the
// wire protocol, so never reuse or renumber them.
enum class ErrorCode : uint16_t {
    kNone = 0,
    kMalformedRequest = 1,
    kUnknownApi = 2,
    kUnsupportedVersion = 3,
    kInvalidArgument = 4,
    kUnknownTopic = 5,
    kTopicExists = 6,
    kOffsetOutOfRange = 7,
    kMessageTooLarge = 8,
    kPartitionOwned = 9,
    kStorage = 10,
    kCorruptData = 11,
    kInternal = 12,
    kNotOwner = 13,
    kNotLeader = 14,
    kTooFewFollowers = 15,
    kNotConfirmed = 16,
    kLogsDiffer = 17,
};

std::string_view error_name(ErrorCode code);

class Error : public std::runtime_error {
public:
    Error(ErrorCode code, const std::string& message) : std::runtime_error(message), code_(code) {}
    ErrorCode code() const { return code_; }

private:
    ErrorCode code_;
};

}  // namespace mk
