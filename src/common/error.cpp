#include "common/error.h"

namespace mk {

std::string_view error_name(ErrorCode code) {
    switch (code) {
        case ErrorCode::kNone: return "none";
        case ErrorCode::kMalformedRequest: return "malformed request";
        case ErrorCode::kUnknownApi: return "unknown api";
        case ErrorCode::kUnsupportedVersion: return "unsupported protocol version";
        case ErrorCode::kInvalidArgument: return "invalid argument";
        case ErrorCode::kUnknownTopic: return "unknown topic";
        case ErrorCode::kTopicExists: return "topic already exists";
        case ErrorCode::kOffsetOutOfRange: return "offset out of range";
        case ErrorCode::kMessageTooLarge: return "message too large";
        case ErrorCode::kPartitionOwned: return "partition owned by another consumer";
        case ErrorCode::kStorage: return "storage error";
        case ErrorCode::kCorruptData: return "corrupt data";
        case ErrorCode::kInternal: return "internal error";
        case ErrorCode::kNotOwner: return "partition not assigned to this consumer";
        case ErrorCode::kNotLeader: return "not the leader";
        case ErrorCode::kTooFewFollowers: return "too few followers";
        case ErrorCode::kNotConfirmed: return "not confirmed in time";
        case ErrorCode::kLogsDiffer: return "logs differ";
    }
    return "unrecognised error";
}

}  // namespace mk
