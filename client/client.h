#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "protocol/messages.h"

namespace mk::client {

// The broker could not be reached or stopped answering. Whether it carried out
// the last request is unknown. Refusals by the broker throw mk::Error instead.
class ConnectionError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct ClientOptions {
    std::string host = "127.0.0.1";
    uint16_t port = 9092;
    std::chrono::milliseconds connect_timeout{5'000};
    std::chrono::milliseconds request_timeout{30'000};  // on top of a fetch's own max_wait_ms
    // If this becomes true, waiting for the broker soon ends with a
    // ConnectionError. Must outlive the client.
    const std::atomic<bool>* cancelled = nullptr;
};

// One connection to the broker with a function for every request. It connects
// on first use, and again after a ConnectionError. Not thread-safe: give each
// thread its own.
class Client {
public:
    explicit Client(ClientOptions options = {});
    ~Client();
    Client(Client&&) noexcept;
    Client& operator=(Client&&) noexcept;

    void ping();

    void create_topic(const std::string& name, const protocol::TopicConfig& config = {});
    std::vector<protocol::TopicInfo> list_topics(uint64_t follower = 0);  // see ListTopicsRequest
    protocol::TopicInfo describe_topic(const std::string& name);
    protocol::ListOffsetsResponse list_offsets(const std::string& topic, uint32_t partition);

    // Returns the offset of the first record.
    uint64_t produce(const std::string& topic, uint32_t partition, std::vector<Record> records);
    protocol::FetchResponse fetch(const protocol::FetchRequest& request);

    protocol::JoinGroupResponse join_group(const protocol::JoinGroupRequest& request);
    void commit(const protocol::CommitRequest& request);
    protocol::NackResponse nack(const protocol::NackRequest& request);
    protocol::DescribeGroupResponse describe_group(const std::string& group, const std::string& topic);

    void disconnect();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mk::client
