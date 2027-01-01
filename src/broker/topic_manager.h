#pragma once

#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "broker/follower_progress.h"
#include "protocol/messages.h"
#include "storage/log.h"

namespace mk {

inline constexpr uint32_t kMaxPartitions = 1024;
inline constexpr uint32_t kMaxRetryBackoffMs = 60'000;
inline constexpr std::string_view kDeadLetterSuffix = ".dlq";

// The rule for topic and group names: 1 to 200 letters, digits, '.', '_' or
// '-', not starting with a dot. Topic names become folder names, so this also
// keeps "../../etc" out.
bool is_valid_name(std::string_view name);

bool is_dead_letter_topic(std::string_view name);

struct Topic {
    std::string name;
    protocol::TopicConfig config;
    std::vector<std::unique_ptr<Log>> partitions;
    std::vector<std::unique_ptr<ConfirmedEnd>> confirmed;  // empty if nobody waits for followers

    // Throws kInvalidArgument if there is no such partition.
    Log& partition(uint32_t number) const;

    // One past the last message that consumers may see: all that are saved, or
    // only those that enough followers have saved as well.
    uint64_t readable_end(uint32_t number) const;
};

// All topics, each in its own folder:
//
//   topics/orders/topic.meta   the settings, as text
//   topics/orders/0/           the log of partition 0
//   topics/orders/1/           ...
//
// Safe to use from any thread. Topics are never deleted, so a Topic stays
// valid for as long as somebody holds the pointer.
class TopicManager {
public:
    // Opens every topic in `dir` and recovers its partitions. Consumers only
    // see what `wait_for_followers` followers have saved.
    TopicManager(std::filesystem::path dir, LogOptions options, uint32_t wait_for_followers = 0);

    // Throws kTopicExists or kInvalidArgument.
    std::shared_ptr<const Topic> create(const std::string& name, const protocol::TopicConfig& config);

    std::shared_ptr<const Topic> get(const std::string& name) const;   // throws kUnknownTopic
    std::shared_ptr<const Topic> find(const std::string& name) const;  // nullptr if missing

    // Where messages of `source` go when they keep failing. Created the first
    // time it is needed, with as many partitions as the source.
    std::shared_ptr<const Topic> dead_letter_topic_for(const Topic& source);

    std::vector<std::shared_ptr<const Topic>> all() const;  // sorted by name

private:
    std::shared_ptr<const Topic> create_locked(const std::string& name, const protocol::TopicConfig& config);
    std::shared_ptr<const Topic> open(const std::string& name, const protocol::TopicConfig& config) const;

    const std::filesystem::path dir_;
    const LogOptions options_;
    const uint32_t wait_for_followers_;
    std::mutex create_mutex_;  // one creation at a time; taken before topics_mutex_
    mutable std::shared_mutex topics_mutex_;
    std::map<std::string, std::shared_ptr<const Topic>> topics_;
};

}  // namespace mk
