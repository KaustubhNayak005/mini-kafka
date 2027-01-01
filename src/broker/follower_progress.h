#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <unordered_map>

namespace mk {

// What a leader knows about its followers. Both classes are safe to use from
// any thread.

// How far one partition is confirmed: `needed` followers have saved everything
// before end(). Kafka calls this the high-water mark. It never moves back.
class ConfirmedEnd {
public:
    // `needed` is at least 1. After a start nobody has reported yet, so nothing
    // after `start`, the oldest message, counts as confirmed.
    ConfirmedEnd(uint32_t needed, uint64_t start) : needed_(needed), end_(start) {}

    // This follower has saved everything before `offset`. True if that
    // confirmed something.
    bool saved_by(uint64_t follower, uint64_t offset);

    uint64_t end() const { return end_.load(std::memory_order_acquire); }

private:
    const uint32_t needed_;
    std::mutex mutex_;
    // Only followers that are past the confirmed end: the others change
    // nothing. So there are never more than `needed` of them.
    std::map<uint64_t, uint64_t> ahead_;  // follower -> offset
    std::atomic<uint64_t> end_;
};

// Which followers are connected. One follower has several connections, and
// after a reconnect an old one can linger, so connections are not enough.
class ConnectedFollowers {
public:
    void seen(uint64_t connection, uint64_t follower);
    void disconnected(uint64_t connection);
    size_t count() const;

private:
    void forget_locked(uint64_t connection);

    mutable std::mutex mutex_;
    std::unordered_map<uint64_t, uint64_t> follower_of_;   // by connection
    std::unordered_map<uint64_t, size_t> connections_of_;  // by follower
};

}  // namespace mk
