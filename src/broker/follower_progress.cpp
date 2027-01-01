#include "broker/follower_progress.h"

#include <algorithm>
#include <functional>
#include <vector>

namespace mk {

bool ConfirmedEnd::saved_by(uint64_t follower, uint64_t offset) {
    std::lock_guard lock(mutex_);
    if (offset <= end_.load()) {
        // It may have been further and have lost its newest messages.
        ahead_.erase(follower);
        return false;
    }
    ahead_[follower] = offset;
    if (ahead_.size() < needed_) return false;

    // The N-th largest offset: N followers are there or further.
    std::vector<uint64_t> offsets;
    for (const auto& [id, saved] : ahead_) offsets.push_back(saved);
    std::sort(offsets.begin(), offsets.end(), std::greater<>());
    const uint64_t confirmed = offsets[needed_ - 1];
    std::erase_if(ahead_, [&](const auto& entry) { return entry.second <= confirmed; });
    end_.store(confirmed, std::memory_order_release);
    return true;
}

void ConnectedFollowers::seen(uint64_t connection, uint64_t follower) {
    std::lock_guard lock(mutex_);
    const auto it = follower_of_.find(connection);
    if (it != follower_of_.end() && it->second == follower) return;
    forget_locked(connection);
    follower_of_[connection] = follower;
    ++connections_of_[follower];
}

void ConnectedFollowers::disconnected(uint64_t connection) {
    std::lock_guard lock(mutex_);
    forget_locked(connection);
}

void ConnectedFollowers::forget_locked(uint64_t connection) {
    const auto it = follower_of_.find(connection);
    if (it == follower_of_.end()) return;
    const auto follower = connections_of_.find(it->second);
    if (--follower->second == 0) connections_of_.erase(follower);
    follower_of_.erase(it);
}

size_t ConnectedFollowers::count() const {
    std::lock_guard lock(mutex_);
    return connections_of_.size();
}

}  // namespace mk
