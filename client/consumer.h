#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "client/client.h"

namespace mk::client {

struct Message {
    uint32_t partition = 0;
    Record record;
};

struct ConsumerOptions {
    ClientOptions client;
    std::string group;
    std::string topic;
    uint32_t member_index = 0;                // this is consumer number `member_index`...
    uint32_t member_count = 1;                // ...of `member_count`; see JoinGroupRequest
    std::chrono::milliseconds max_wait{500};  // how long poll() waits for a message
    uint32_t max_bytes = 1024 * 1024;         // per partition and poll
    // After a lost connection, how long to keep trying to get back in.
    std::chrono::milliseconds rejoin_timeout{30'000};
};

struct ConsumerStats {
    uint64_t processed = 0;
    uint64_t failed = 0;         // handler calls that threw
    uint64_t dead_lettered = 0;  // messages given up on
    uint64_t skipped = 0;        // deleted by retention before we got to them
};

// Reads a topic as part of a consumer group. The broker remembers how far the
// group got, so a restarted consumer continues where it stopped.
//
// Delivery is at-least-once: messages handled but not yet committed when a
// consumer dies are delivered again. Handlers should cope with repeats.
class Consumer {
public:
    explicit Consumer(ConsumerOptions options);
    ~Consumer();
    Consumer(Consumer&&) noexcept;
    Consumer& operator=(Consumer&&) noexcept;

    // The easy way: calls `handler` for every message until `stop` is true and
    // commits as it goes. If the handler throws, the message is retried after a
    // growing pause while other partitions carry on, and moved to the topic's
    // dead-letter topic after the topic's max_attempts.
    void run(const std::function<void(const Message&)>& handler, const std::atomic<bool>& stop);

    // The manual way. Messages of one partition arrive in order. Empty if
    // nothing came within max_wait.
    std::vector<Message> poll();

    // This message and everything before it in its partition is done.
    void commit(const Message& message);

    // This message failed; everything before it in its partition is done. The
    // next polls continue with this message again (after the pause the broker
    // asks for), or with the one after it if it was dead-lettered. Ignore later
    // messages of the same partition that the last poll() returned: they come
    // again.
    protocol::NackResponse nack(const Message& message, const std::string& reason);

    const ConsumerStats& stats() const;
    std::vector<uint32_t> partitions() const;  // assigned to this consumer

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mk::client
