#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "network/server.h"
#include "storage/log.h"

namespace mk {

struct LeaderAddress {
    std::string host;
    uint16_t port = 0;
};

struct BrokerOptions {
    std::filesystem::path data_dir;
    LogOptions log;
    uint32_t max_message_bytes = 1024 * 1024;              // key + value + headers
    std::chrono::milliseconds fsync_interval{200};         // used with FsyncMode::kInterval
    std::chrono::milliseconds retention_interval{30'000};  // how often to look for old segments

    // Makes this broker a follower: it copies everything from its leader, and
    // refuses clients that want to read or write.
    std::optional<LeaderAddress> follow;

    // For a leader: a message counts only once so many followers have saved it
    // too. Until then its producer waits, at most for `follower_timeout`, and
    // consumers do not see it.
    uint32_t wait_for_followers = 0;
    std::chrono::milliseconds follower_timeout{10'000};
};

// Everything between the network and the files: decodes requests, runs them
// against topics and consumer groups, and builds the replies.
class Broker : public net::Handler {
public:
    // Opens (or creates) the data folder and recovers every partition. Throws
    // if another broker is using the folder.
    explicit Broker(BrokerOptions options);
    ~Broker() override;

    // Called whenever new messages become readable, so that the server can
    // answer waiting fetches. Set it before the first request arrives.
    void set_wake(std::function<void()> wake);

    net::Reply handle(uint64_t connection, std::string_view frame, bool may_wait) override;
    void disconnected(uint64_t connection) override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mk
