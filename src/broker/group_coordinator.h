#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "broker/offset_store.h"
#include "broker/topic_manager.h"
#include "protocol/messages.h"

namespace mk {

// Added to a message when it is moved to a dead-letter topic.
namespace dead_letter_header {
inline constexpr std::string_view kTopic = "x-original-topic";
inline constexpr std::string_view kPartition = "x-original-partition";
inline constexpr std::string_view kOffset = "x-original-offset";
inline constexpr std::string_view kGroup = "x-group";
inline constexpr std::string_view kAttempts = "x-attempts";
inline constexpr std::string_view kError = "x-error";
}  // namespace dead_letter_header

// Shares a topic's partitions among the consumers of a group, and keeps track
// of what each group has finished and how often a message has failed.
//
// A consumer owns its partitions for as long as its connection is open. Only
// the owner may commit or report failures, and the server handles one request
// per connection at a time, so the progress of a partition never has two
// writers. That is why the slow work here happens without holding the mutex.
//
// Safe to use from any thread.
class GroupCoordinator {
public:
    GroupCoordinator(TopicManager& topics, OffsetStore& offsets) : topics_(topics), offsets_(offsets) {}

    // Call once at startup, before anybody can append. A log can come back
    // shorter than it was (see FsyncMode), and new messages then get offsets
    // that a group believes it has finished. Moves such groups back to the end
    // of the log, so that they do not skip those messages.
    void rewind_to_log_ends();

    // Takes every partition p with p % member_count == member_index, or none
    // of them: throws kPartitionOwned if another connection has one. Replaces
    // what this connection held before for the same group and topic.
    protocol::JoinGroupResponse join(uint64_t connection, const protocol::JoinGroupRequest& request);

    void commit(uint64_t connection, const protocol::CommitRequest& request);
    protocol::NackResponse nack(uint64_t connection, const protocol::NackRequest& request);
    protocol::DescribeGroupResponse describe(const protocol::DescribeGroupRequest& request) const;

    void release(uint64_t connection);  // the connection is gone

private:
    using GroupTopic = std::pair<std::string, std::string>;
    using Owners = std::map<uint32_t, uint64_t>;  // partition -> connection

    void require_owner(uint64_t connection, const GroupTopic& group_topic, uint32_t partition) const;
    void release_locked(uint64_t connection, const GroupTopic& group_topic);
    std::string dead_letter(const Topic& topic, uint32_t partition, Record record, uint32_t attempts,
                            const protocol::NackRequest& request);

    TopicManager& topics_;
    OffsetStore& offsets_;

    mutable std::mutex mutex_;
    std::map<GroupTopic, Owners> owners_;
    std::unordered_map<uint64_t, std::set<GroupTopic>> joined_;  // what to release for a connection
};

}  // namespace mk
