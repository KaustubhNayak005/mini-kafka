#include "broker/group_coordinator.h"

#include <algorithm>
#include <cstdio>
#include <limits>

#include "common/error.h"

namespace mk {
namespace {

constexpr size_t kMaxErrorText = 1000;

[[noreturn]] void throw_out_of_range(uint64_t offset, uint64_t start, uint64_t end) {
    throw Error(ErrorCode::kOffsetOutOfRange, "offset " + std::to_string(offset) + " is outside " +
                                                  std::to_string(start) + ".." + std::to_string(end));
}

// 1x, 2x, 4x, ... the topic's pause, but never more than a minute.
uint32_t backoff_ms(uint32_t base_ms, uint32_t attempts) {
    const uint64_t doubled = uint64_t{base_ms} << std::min(attempts - 1, 31u);
    return static_cast<uint32_t>(std::min<uint64_t>(doubled, kMaxRetryBackoffMs));
}

}  // namespace

void GroupCoordinator::rewind_to_log_ends() {
    bool changed = false;
    for (const auto& [key, progress] : offsets_.all()) {
        const auto topic = topics_.find(key.topic);
        if (!topic || key.partition >= topic->partitions.size()) continue;
        const uint64_t end = topic->partitions[key.partition]->end_offset();
        // At exactly the end the position is right, but failures counted there
        // belong to a message that is gone.
        if (progress.offset < end || (progress.offset == end && progress.attempts == 0)) continue;
        offsets_.put(key, {end, 0});
        changed = true;
        std::fprintf(stderr, "group %s: moved back from %llu to %llu in %s/%u, where the log now ends\n",
                     key.group.c_str(), static_cast<unsigned long long>(progress.offset),
                     static_cast<unsigned long long>(end), key.topic.c_str(), key.partition);
    }
    // Not left to the background: if a second power cut brought the old
    // position back once the log has grown past it, nothing would notice.
    if (changed) offsets_.flush();
}

protocol::JoinGroupResponse GroupCoordinator::join(uint64_t connection, const protocol::JoinGroupRequest& request) {
    if (!is_valid_name(request.group)) {
        throw Error(ErrorCode::kInvalidArgument,
                    "a group name is 1 to 200 letters, digits, '.', '_' or '-', and does not start with '.'");
    }
    if (request.member_index >= request.member_count) {
        throw Error(ErrorCode::kInvalidArgument, "the consumer number must be smaller than the number of consumers");
    }
    const auto topic = topics_.get(request.topic);
    const auto count = static_cast<uint32_t>(topic->partitions.size());
    const auto is_mine = [&](uint32_t p) { return p % request.member_count == request.member_index; };

    const GroupTopic group_topic{request.group, request.topic};
    {
        std::lock_guard lock(mutex_);
        if (const auto it = owners_.find(group_topic); it != owners_.end()) {
            for (const auto& [partition, owner] : it->second) {
                if (is_mine(partition) && owner != connection) {
                    throw Error(ErrorCode::kPartitionOwned, "partition " + std::to_string(partition) + " of '" +
                                                                request.topic + "' belongs to another consumer of '" +
                                                                request.group + "'");
                }
            }
        }
        release_locked(connection, group_topic);
        for (uint32_t p = 0; p < count; ++p) {
            if (is_mine(p)) owners_[group_topic][p] = connection;
        }
        joined_[connection].insert(group_topic);
    }

    protocol::JoinGroupResponse response;
    for (uint32_t p = 0; p < count; ++p) {
        if (!is_mine(p)) continue;
        const Log& log = *topic->partitions[p];
        const uint64_t start = log.start_offset();
        // Retention may have deleted what came next, and a power cut can take
        // back messages that were already committed: stay inside the log.
        const auto saved = offsets_.get({request.group, request.topic, p}).value_or(OffsetStore::Progress{start, 0});
        const uint64_t offset = std::clamp(saved.offset, start, std::max(start, log.end_offset()));
        response.assignments.push_back({p, offset, offset == saved.offset ? saved.attempts : 0});
    }
    return response;
}

void GroupCoordinator::require_owner(uint64_t connection, const GroupTopic& group_topic, uint32_t partition) const {
    std::lock_guard lock(mutex_);
    if (const auto it = owners_.find(group_topic); it != owners_.end()) {
        const auto owner = it->second.find(partition);
        if (owner != it->second.end() && owner->second == connection) return;
    }
    throw Error(ErrorCode::kNotOwner, "partition " + std::to_string(partition) + " of '" + group_topic.second +
                                          "' is not assigned to this connection; join the group first");
}

void GroupCoordinator::commit(uint64_t connection, const protocol::CommitRequest& request) {
    const auto topic = topics_.get(request.topic);
    const Log& log = topic->partition(request.partition);
    require_owner(connection, {request.group, request.topic}, request.partition);

    const uint64_t start = log.start_offset();
    const uint64_t end = log.end_offset();
    if (request.offset < start || request.offset > end) throw_out_of_range(request.offset, start, end);

    const OffsetStore::Key key{request.group, request.topic, request.partition};
    const auto saved = offsets_.get(key);
    // Nothing new. Writing it would also forget how often the next message
    // has failed, and a poison message could then be retried for ever.
    if (saved && saved->offset == request.offset) return;
    offsets_.put(key, {request.offset, 0});
}

protocol::NackResponse GroupCoordinator::nack(uint64_t connection, const protocol::NackRequest& request) {
    const auto topic = topics_.get(request.topic);
    const Log& log = topic->partition(request.partition);
    require_owner(connection, {request.group, request.topic}, request.partition);

    const uint64_t start = log.start_offset();
    const uint64_t end = log.end_offset();
    if (request.offset < start || request.offset >= end) throw_out_of_range(request.offset, start, end);

    const OffsetStore::Key key{request.group, request.topic, request.partition};
    const auto saved = offsets_.get(key);
    uint32_t attempts = saved && saved->offset == request.offset ? saved->attempts : 0;
    if (attempts < std::numeric_limits<uint32_t>::max()) ++attempts;

    protocol::NackResponse response;
    response.attempts = attempts;
    const uint32_t limit = is_dead_letter_topic(topic->name) ? 0 : topic->config.max_attempts;
    if (limit == 0 || attempts < limit) {
        offsets_.put(key, {request.offset, attempts});
        response.retry_after_ms = backoff_ms(topic->config.retry_backoff_ms, attempts);
        return response;
    }

    // The order matters. If the broker dies between these two steps, the
    // message is dead-lettered a second time; the other way round it would be
    // gone.
    response.dead_letter_topic =
        dead_letter(*topic, request.partition, log.read_one(request.offset), attempts, request);
    offsets_.put(key, {request.offset + 1, 0});
    response.dead_lettered = true;
    return response;
}

std::string GroupCoordinator::dead_letter(const Topic& topic, uint32_t partition, Record record, uint32_t attempts,
                                          const protocol::NackRequest& request) {
    const auto add = [&](std::string_view name, std::string value) {
        record.headers.push_back({std::string(name), std::move(value)});
    };
    add(dead_letter_header::kTopic, topic.name);
    add(dead_letter_header::kPartition, std::to_string(partition));
    add(dead_letter_header::kOffset, std::to_string(request.offset));
    add(dead_letter_header::kGroup, request.group);
    add(dead_letter_header::kAttempts, std::to_string(attempts));
    add(dead_letter_header::kError, request.reason.substr(0, kMaxErrorText));

    const auto target = topics_.dead_letter_topic_for(topic);
    Log& log = *target->partitions[partition % target->partitions.size()];
    std::vector<Record> one;
    one.push_back(std::move(record));
    log.append(one);
    log.flush();
    return target->name;
}

protocol::DescribeGroupResponse GroupCoordinator::describe(const protocol::DescribeGroupRequest& request) const {
    const auto topic = topics_.get(request.topic);
    Owners owners;
    {
        std::lock_guard lock(mutex_);
        if (const auto it = owners_.find({request.group, request.topic}); it != owners_.end()) owners = it->second;
    }
    protocol::DescribeGroupResponse response;
    for (uint32_t p = 0; p < topic->partitions.size(); ++p) {
        const auto saved = offsets_.get({request.group, request.topic, p});
        protocol::DescribeGroupResponse::Partition info;
        info.partition = p;
        if (saved) {
            info.committed = saved->offset;
            info.attempts = saved->attempts;
        }
        info.start_offset = topic->partitions[p]->start_offset();
        info.end_offset = topic->partitions[p]->end_offset();
        info.owned = owners.contains(p);
        response.partitions.push_back(info);
    }
    return response;
}

void GroupCoordinator::release_locked(uint64_t connection, const GroupTopic& group_topic) {
    const auto it = owners_.find(group_topic);
    if (it == owners_.end()) return;
    std::erase_if(it->second, [&](const auto& entry) { return entry.second == connection; });
    if (it->second.empty()) owners_.erase(it);
}

void GroupCoordinator::release(uint64_t connection) {
    std::lock_guard lock(mutex_);
    const auto it = joined_.find(connection);
    if (it == joined_.end()) return;
    for (const GroupTopic& group_topic : it->second) release_locked(connection, group_topic);
    joined_.erase(it);
}

}  // namespace mk
