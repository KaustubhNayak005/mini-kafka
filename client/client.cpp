#include "client/client.h"

#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <system_error>

#include "client/connection.h"

namespace mk::client {
namespace {

// More than any broker sends. Anything larger is not our protocol.
constexpr uint32_t kMaxAnswerBytes = 256 * 1024 * 1024;

constexpr int kCancelCheckMs = 100;

std::string reason(int code) {
    return std::generic_category().message(code);
}

}  // namespace

void Connection::connect() {
    const std::string where = options_.host + ":" + std::to_string(options_.port);
    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;
    addrinfo* found = nullptr;
    const int code = ::getaddrinfo(options_.host.c_str(), std::to_string(options_.port).c_str(), &hints, &found);
    if (code != 0) throw ConnectionError("cannot find '" + options_.host + "': " + ::gai_strerror(code));
    const std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses(found, ::freeaddrinfo);

    const Clock::time_point deadline = Clock::now() + options_.connect_timeout;
    std::string problem = "no address";
    for (const addrinfo* a = addresses.get(); a != nullptr; a = a->ai_next) {
        // Non-blocking, so that every wait below can have a time limit.
        fd_ = UniqueFd(::socket(a->ai_family, a->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, a->ai_protocol));
        if (!fd_.valid()) {
            problem = reason(errno);
            continue;
        }
        if (::connect(fd_.get(), a->ai_addr, a->ai_addrlen) != 0) {
            if (errno != EINPROGRESS && errno != EINTR) {
                problem = reason(errno);
                continue;
            }
            try {
                wait_until_ready(POLLOUT, deadline);
            } catch (const ConnectionError& e) {
                problem = e.what();
                continue;
            }
            int result = 0;
            socklen_t size = sizeof result;
            ::getsockopt(fd_.get(), SOL_SOCKET, SO_ERROR, &result, &size);
            if (result != 0) {
                problem = reason(result);
                continue;
            }
        }
        // Without this the kernel may hold back a small request for 40 ms.
        const int on = 1;
        ::setsockopt(fd_.get(), IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
        return;
    }
    fd_.reset();
    throw ConnectionError("cannot connect to " + where + ": " + problem);
}

void Connection::wait_until_ready(short events, Clock::time_point deadline) {
    while (true) {
        if (options_.cancelled != nullptr && *options_.cancelled) throw ConnectionError("cancelled");
        const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
        const int longest = options_.cancelled != nullptr ? kCancelCheckMs : INT_MAX;
        pollfd p{fd_.get(), events, 0};
        const int ready = ::poll(&p, 1, static_cast<int>(std::clamp<long long>(left, 0, longest)));
        if (ready > 0) return;  // also for errors: the next call on the socket reports them
        if (ready < 0 && errno != EINTR) throw ConnectionError("poll: " + reason(errno));
        if (ready == 0 && left <= 0) throw ConnectionError("no answer in time");
    }
}

void Connection::send_all(std::string_view data, Clock::time_point deadline) {
    while (!data.empty()) {
        const ssize_t sent = ::send(fd_.get(), data.data(), data.size(), MSG_NOSIGNAL);
        if (sent >= 0) {
            data.remove_prefix(static_cast<size_t>(sent));
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            wait_until_ready(POLLOUT, deadline);
        } else if (errno != EINTR) {
            throw ConnectionError("lost the connection to the broker: " + reason(errno));
        }
    }
}

void Connection::receive_exactly(char* data, size_t size, Clock::time_point deadline) {
    while (size > 0) {
        const ssize_t got = ::recv(fd_.get(), data, size, 0);
        if (got > 0) {
            data += got;
            size -= static_cast<size_t>(got);
        } else if (got == 0) {
            throw ConnectionError("the broker closed the connection");
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            wait_until_ready(POLLIN, deadline);
        } else if (errno != EINTR) {
            throw ConnectionError("lost the connection to the broker: " + reason(errno));
        }
    }
}

// Returns the body of the answer, which stays valid until the next call.
std::string_view Connection::exchange(uint32_t id, std::string_view frame, std::chrono::milliseconds extra) {
    if (!fd_.valid()) connect();

    protocol::ResponseHeader header;
    std::string message;
    std::string_view body;
    try {
        const Clock::time_point deadline = Clock::now() + options_.request_timeout + extra;
        send_all(frame, deadline);

        std::array<char, sizeof(uint32_t)> prefix{};
        receive_exactly(prefix.data(), prefix.size(), deadline);
        const auto size = load_le<uint32_t>(prefix.data());
        if (size < protocol::kResponseHeaderSize || size > kMaxAnswerBytes) {
            throw ConnectionError("this is not a mini-kafka broker, or not one we understand");
        }
        answer_.resize(size);
        receive_exactly(answer_.data(), answer_.size(), deadline);

        ByteReader r(answer_);
        header = protocol::ResponseHeader::decode(r);
        if (header.correlation_id != id) throw ConnectionError("the broker answered a different request");
        body = r.raw(r.remaining());
        if (header.error != ErrorCode::kNone) message = ByteReader(body).str();
    } catch (const ConnectionError&) {
        disconnect();
        throw;
    } catch (const Error& e) {
        disconnect();
        throw ConnectionError(std::string("the broker's answer makes no sense: ") + e.what());
    }
    // A clear refusal. The connection itself is fine and stays open.
    if (header.error != ErrorCode::kNone) {
        throw Error(header.error, message.empty() ? std::string(error_name(header.error)) : message);
    }
    return body;
}

struct Client::Impl {
    Connection connection;
};

Client::Client(ClientOptions options) : impl_(new Impl{Connection(std::move(options))}) {}
Client::~Client() = default;
Client::Client(Client&&) noexcept = default;
Client& Client::operator=(Client&&) noexcept = default;

void Client::ping() {
    impl_->connection.call(protocol::PingRequest{});
}

void Client::create_topic(const std::string& name, const protocol::TopicConfig& config) {
    protocol::CreateTopicRequest request;
    request.name = name;
    request.config = config;
    impl_->connection.call(request);
}

std::vector<protocol::TopicInfo> Client::list_topics(uint64_t follower) {
    return impl_->connection.call(protocol::ListTopicsRequest{follower}).topics;
}

protocol::TopicInfo Client::describe_topic(const std::string& name) {
    return impl_->connection.call(protocol::DescribeTopicRequest{name});
}

protocol::ListOffsetsResponse Client::list_offsets(const std::string& topic, uint32_t partition) {
    return impl_->connection.call(protocol::ListOffsetsRequest{topic, partition});
}

uint64_t Client::produce(const std::string& topic, uint32_t partition, std::vector<Record> records) {
    return impl_->connection.call(protocol::ProduceRequest{topic, partition, std::move(records)}).base_offset;
}

protocol::FetchResponse Client::fetch(const protocol::FetchRequest& request) {
    return impl_->connection.call(request, std::chrono::milliseconds(request.max_wait_ms));
}

protocol::JoinGroupResponse Client::join_group(const protocol::JoinGroupRequest& request) {
    return impl_->connection.call(request);
}

void Client::commit(const protocol::CommitRequest& request) {
    impl_->connection.call(request);
}

protocol::NackResponse Client::nack(const protocol::NackRequest& request) {
    return impl_->connection.call(request);
}

protocol::DescribeGroupResponse Client::describe_group(const std::string& group, const std::string& topic) {
    return impl_->connection.call(protocol::DescribeGroupRequest{group, topic});
}

void Client::disconnect() {
    impl_->connection.disconnect();
}

}  // namespace mk::client
