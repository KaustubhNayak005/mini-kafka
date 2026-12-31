#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

#include "client/client.h"
#include "common/file.h"

// Shared by Client, Producer and Consumer. Not part of the public interface.
namespace mk::client {

// One TCP connection that sends a request and waits for its answer.
class Connection {
public:
    explicit Connection(ClientOptions options) : options_(std::move(options)) {}

    // `extra` is time the broker may spend waiting on purpose (a long poll).
    template <typename Request>
    typename Request::Response call(const Request& request, std::chrono::milliseconds extra = {}) {
        const uint32_t id = next_id_++;
        const std::string_view body = exchange(id, protocol::request_frame(id, request), extra);
        try {
            ByteReader r(body);
            auto response = Request::Response::decode(r);
            r.expect_end();
            return response;
        } catch (const Error& e) {
            // We no longer agree with the broker about where messages start and
            // end, so this connection cannot be used again.
            disconnect();
            throw ConnectionError(std::string("the broker's answer makes no sense: ") + e.what());
        }
    }

    void disconnect() { fd_.reset(); }

private:
    using Clock = std::chrono::steady_clock;

    void connect();
    std::string_view exchange(uint32_t id, std::string_view frame, std::chrono::milliseconds extra);
    void send_all(std::string_view data, Clock::time_point deadline);
    void receive_exactly(char* data, size_t size, Clock::time_point deadline);
    void wait_until_ready(short events, Clock::time_point deadline);

    ClientOptions options_;
    UniqueFd fd_;
    uint32_t next_id_ = 1;
    std::string answer_;  // kept between calls so that its memory is reused
};

}  // namespace mk::client
