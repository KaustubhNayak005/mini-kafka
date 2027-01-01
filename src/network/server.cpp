#include "network/server.h"

#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstring>
#include <utility>

#include "common/bytes.h"
#include "common/error.h"

namespace mk::net {
namespace {

constexpr uint64_t kListenerTag = 0;
constexpr uint64_t kWakeupTag = 1;
constexpr size_t kReadChunk = 256 * 1024;
constexpr size_t kReadAhead = 64 * 1024;    // how much of the next request to take in early
constexpr size_t kSmallBuffer = 64 * 1024;  // an idle connection may keep buffers up to this size
constexpr uint64_t kSendfileChunk = 1024 * 1024;
// How much one connection may move before the others get their turn. epoll
// reports it again right away if there is more to do.
constexpr size_t kReceiveTurn = 1024 * 1024;
constexpr uint64_t kSendTurn = 2 * 1024 * 1024;

UniqueFd listen_on(const std::string& host, uint16_t port) {
    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE | AI_NUMERICSERV;
    addrinfo* found = nullptr;
    const int code = ::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &found);
    if (code != 0) {
        throw Error(ErrorCode::kInvalidArgument, "cannot listen on '" + host + "': " + ::gai_strerror(code));
    }
    const std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses(found, ::freeaddrinfo);

    int last_error = 0;
    for (const addrinfo* a = addresses.get(); a != nullptr; a = a->ai_next) {
        UniqueFd fd(::socket(a->ai_family, a->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, a->ai_protocol));
        const int on = 1;
        if (fd.valid() && ::setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &on, sizeof on) == 0 &&
            ::bind(fd.get(), a->ai_addr, a->ai_addrlen) == 0 && ::listen(fd.get(), SOMAXCONN) == 0) {
            return fd;
        }
        last_error = errno;
    }
    errno = last_error;
    throw_errno("listen on " + host + ":" + std::to_string(port));
}

uint16_t bound_port(int fd) {
    sockaddr_storage address{};
    socklen_t size = sizeof address;
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address), &size) != 0) throw_errno("getsockname");
    return ntohs(address.ss_family == AF_INET6 ? reinterpret_cast<const sockaddr_in6*>(&address)->sin6_port
                                               : reinterpret_cast<const sockaddr_in*>(&address)->sin_port);
}

void tune(int fd) {
    const int on = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    // Notice clients whose machine vanished without saying goodbye, so that
    // their partitions are released.
    const int idle = 30;
    const int interval = 10;
    const int probes = 3;
    ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &on, sizeof on);
    ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof idle);
    ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof interval);
    ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &probes, sizeof probes);
}

void release(std::string& buffer) {
    std::string().swap(buffer);  // clear() would keep the memory
}

void drop_frame(std::string& buffer) {
    if (buffer.capacity() > kSmallBuffer) release(buffer);
}

void watch(int epoll, int operation, int fd, uint32_t events, uint64_t tag) {
    epoll_event event{};
    event.events = events;
    event.data.u64 = tag;
    if (::epoll_ctl(epoll, operation, fd, &event) != 0) throw_errno("epoll_ctl");
}

}  // namespace

Server::Server(ServerOptions options, Handler& handler)
    : options_(std::move(options)),
      handler_(handler),
      listener_(listen_on(options_.host, options_.port)),
      epoll_(::epoll_create1(EPOLL_CLOEXEC)),
      wakeup_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      scratch_(kReadChunk),
      workers_(options_.workers) {
    if (!epoll_.valid() || !wakeup_.valid()) throw_errno("epoll setup");
    ::signal(SIGPIPE, SIG_IGN);
    port_ = bound_port(listener_.get());
    watch(epoll_.get(), EPOLL_CTL_ADD, listener_.get(), EPOLLIN, kListenerTag);
    watch(epoll_.get(), EPOLL_CTL_ADD, wakeup_.get(), EPOLLIN, kWakeupTag);
}

Server::~Server() {
    workers_.stop();
}

void Server::signal_loop() {
    const uint64_t one = 1;
    // Can only fail if the counter is full, and then the loop is awake anyway.
    [[maybe_unused]] const ssize_t ignored = ::write(wakeup_.get(), &one, sizeof one);
}

void Server::stop() {
    stopping_.store(true);
    signal_loop();
}

void Server::wake() {
    if (!recheck_waiting_.exchange(true)) signal_loop();
}

void Server::run() {
    std::array<epoll_event, 256> events;
    while (!stopping_) {
        const int count = ::epoll_wait(epoll_.get(), events.data(), static_cast<int>(events.size()), timeout_ms());
        if (count < 0 && errno != EINTR) throw_errno("epoll_wait");
        now_ = Clock::now();

        for (int i = 0; i < count; ++i) {
            const uint64_t tag = events[static_cast<size_t>(i)].data.u64;
            if (tag == kListenerTag) {
                accept_new();
            } else if (tag == kWakeupTag) {
                uint64_t ignored = 0;
                [[maybe_unused]] const ssize_t n = ::read(wakeup_.get(), &ignored, sizeof ignored);
            } else if (const auto it = connections_.find(tag); it != connections_.end() && !it->second.dead) {
                on_event(it->second, events[static_cast<size_t>(i)].events);
            }
        }
        collect_finished();
        check_waiting();
        check_stalled();
        sweep();

        if (accept_again_ && Clock::now() >= *accept_again_) {
            accept_again_.reset();
            watch(epoll_.get(), EPOLL_CTL_ADD, listener_.get(), EPOLLIN, kListenerTag);
        }
    }

    // Stop taking requests, let the running ones finish, and send what we can.
    listener_.reset();
    workers_.stop();
    collect_finished();
    for (auto& [id, connection] : connections_) kill(connection);
    sweep();
}

int Server::timeout_ms() const {
    Clock::time_point next = std::min(next_deadline_, next_stall_check_);
    if (accept_again_) next = std::min(next, *accept_again_);
    if (next == Clock::time_point::max()) return -1;
    const auto left = std::chrono::ceil<std::chrono::milliseconds>(next - Clock::now()).count();
    return static_cast<int>(std::clamp<long long>(left, 0, INT_MAX));
}

void Server::accept_new() {
    while (true) {
        UniqueFd fd(::accept4(listener_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
        if (!fd.valid()) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            // Out of file descriptors or memory: the connection stays queued,
            // so epoll would report it again at once. Give it a moment.
            if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) pause_accepting();
            return;
        }
        if (connections_.size() >= options_.max_connections) continue;  // closes it
        tune(fd.get());

        const uint64_t id = next_id_++;
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.u64 = id;
        // One client we cannot watch must not bring the whole server down.
        if (::epoll_ctl(epoll_.get(), EPOLL_CTL_ADD, fd.get(), &event) != 0) continue;

        Connection& c = connections_[id];
        c.id = id;
        c.fd = std::move(fd);
        c.armed = EPOLLIN;
        connection_count_ = connections_.size();
    }
}

void Server::pause_accepting() {
    ::epoll_ctl(epoll_.get(), EPOLL_CTL_DEL, listener_.get(), nullptr);
    accept_again_ = Clock::now() + std::chrono::milliseconds(100);
}

void Server::on_event(Connection& c, uint32_t events) {
    if (events & (EPOLLERR | EPOLLHUP)) return kill(c);
    if (events & EPOLLIN) receive(c);
    if (!c.dead && (events & EPOLLOUT)) send_output(c);
    if (!c.dead) start_next(c);
    if (!c.dead) after_step(c);
}

// Everything that has to be brought up to date after a connection has moved on.
void Server::after_step(Connection& c) {
    count_buffers(c);
    while (large_buffer_bytes_ > options_.max_buffer_bytes && cut_off_largest()) {}
    if (!c.dead) update_interest(c);
    if (c.half_way()) next_stall_check_ = std::min(next_stall_check_, now_ + options_.stall_limit / 4);
}

void Server::count_buffers(Connection& c) {
    size_t bytes = 0;
    for (const std::string* buffer : {&c.input, &c.frame_buffer}) {
        if (buffer->capacity() > kSmallBuffer) bytes += buffer->capacity();
    }
    large_buffer_bytes_ += bytes - c.counted_buffer_bytes;  // may wrap around, and back
    c.counted_buffer_bytes = bytes;
}

// Requests that have arrived completely are left alone: they are being handled
// and give their memory back soon. Returns false if there are no others.
bool Server::cut_off_largest() {
    Connection* largest = nullptr;
    for (auto& [id, connection] : connections_) {
        const size_t size = connection.input.capacity();
        if (size > kSmallBuffer && (largest == nullptr || size > largest->input.capacity())) largest = &connection;
    }
    if (largest == nullptr) return false;
    kill(*largest);
    return true;
}

// While a request is being handled we take in only a little of the next one.
// The client then fills its own buffers and slows down: backpressure for free.
size_t Server::input_limit(const Connection& c) const {
    if (c.busy || c.ready || c.sending()) return kReadAhead;
    size_t wanted = kReadAhead;
    if (c.unread() >= sizeof(uint32_t)) {
        const size_t frame = sizeof(uint32_t) + load_le<uint32_t>(c.input.data() + c.input_used);
        wanted = std::max(wanted, std::min<size_t>(frame, sizeof(uint32_t) + options_.max_frame_bytes));
    }
    return wanted;
}

void Server::receive(Connection& c) {
    for (size_t received = 0; received < kReceiveTurn && c.unread() < input_limit(c);) {
        const ssize_t got = ::recv(c.fd.get(), scratch_.data(), scratch_.size(), 0);
        if (got > 0) {
            c.input.append(scratch_.data(), static_cast<size_t>(got));
            received += static_cast<size_t>(got);
            c.last_progress = now_;
        } else if (got == 0) {
            c.peer_done = true;
            // Nobody is left to read the answer to a waiting request.
            if (c.ready) kill(c);
            return;
        } else if (errno == EINTR) {
            continue;
        } else {
            if (errno != EAGAIN && errno != EWOULDBLOCK) kill(c);
            return;
        }
    }
}

// Starts the next request if one has fully arrived and nothing is in progress.
void Server::start_next(Connection& c) {
    if (c.busy || c.ready || c.sending()) return;
    if (c.close_after_send) return kill(c);

    const size_t have = c.unread();
    const char* front = c.input.data() + c.input_used;
    if (have >= sizeof(uint32_t)) {
        const auto size = load_le<uint32_t>(front);
        if (size > options_.max_frame_bytes) return kill(c);
        if (have - sizeof(uint32_t) >= size) {
            const size_t start = c.input_used + sizeof(uint32_t);
            c.input_used = start + size;
            if (size > kSmallBuffer) {
                // Large: hand over the buffer itself instead of a copy.
                std::string rest = c.input.substr(c.input_used);
                c.frame_buffer = std::move(c.input);
                c.frame = std::string_view(c.frame_buffer).substr(start, size);
                c.input = std::move(rest);
                c.input_used = 0;
            } else {
                c.frame_buffer.assign(c.input, start, size);
                c.frame = c.frame_buffer;
                c.drop_input();
            }
            return dispatch(c, true);
        }
    }
    if (c.peer_done) kill(c);  // no complete request will ever come
}

// Removes the handled part of the input, once that is worth the effort.
void Server::Connection::drop_input() {
    if (input_used == input.size()) {
        input.clear();
        if (input.capacity() > kSmallBuffer) release(input);
    } else if (input_used > kReadAhead) {
        input.erase(0, input_used);
    } else {
        return;
    }
    input_used = 0;
}

void Server::dispatch(Connection& c, bool may_wait) {
    c.busy = true;
    // The connection cannot be erased while busy is set, and the network
    // thread leaves `frame` alone until the reply is back.
    workers_.submit([this, id = c.id, frame = c.frame, may_wait] {
        Reply reply = handler_.handle(id, frame, may_wait);
        {
            std::lock_guard lock(finished_mutex_);
            finished_.push_back({id, std::move(reply)});
        }
        signal_loop();
    });
}

void Server::collect_finished() {
    std::vector<Finished> finished;
    {
        std::lock_guard lock(finished_mutex_);
        finished.swap(finished_);
    }
    for (Finished& f : finished) {
        Connection& c = connections_.at(f.connection);
        c.busy = false;
        if (c.dead) {
            dead_.push_back(c.id);
            continue;
        }
        if (f.reply.wait) {
            if (stopping_ || c.peer_done) {
                kill(c);
                continue;
            }
            c.ready = std::move(f.reply.wait->ready);
            c.finish = std::move(f.reply.wait->finish);
            if (c.finish) drop_frame(c.frame_buffer);  // the request has been dealt with
            c.deadline = Clock::now() + f.reply.wait->limit;
            next_deadline_ = std::min(next_deadline_, c.deadline);
            waiting_.insert(c.id);
            // Data may have arrived between the handler looking and us
            // getting here, so look once more.
            recheck_waiting_ = true;
            after_step(c);
        } else {
            take_reply(c, std::move(f.reply));
        }
    }
}

void Server::take_reply(Connection& c, Reply reply) {
    drop_frame(c.frame_buffer);
    c.output = std::move(reply.chunks);
    c.output_index = 0;
    c.output_sent = 0;
    c.last_progress = now_;
    c.close_after_send = reply.close;
    send_output(c);
    if (!c.dead && !stopping_) start_next(c);
    if (!c.dead) after_step(c);
}

void Server::check_waiting() {
    const bool recheck = recheck_waiting_.exchange(false);
    if (waiting_.empty()) {
        // Forget the deadline of a client that has left, or epoll_wait() would
        // return at once for ever after.
        next_deadline_ = Clock::time_point::max();
        return;
    }
    const Clock::time_point now = Clock::now();
    if (!recheck && now < next_deadline_) return;

    next_deadline_ = Clock::time_point::max();
    for (auto it = waiting_.begin(); it != waiting_.end();) {
        Connection& c = connections_.at(*it);
        if (!c.dead && now < c.deadline && !c.ready()) {
            next_deadline_ = std::min(next_deadline_, c.deadline);
            ++it;
            continue;
        }
        it = waiting_.erase(it);
        if (c.dead) continue;
        c.ready = nullptr;
        if (const auto finish = std::exchange(c.finish, nullptr)) {
            take_reply(c, finish());
        } else {
            dispatch(c, false);
        }
    }
}

void Server::check_stalled() {
    if (now_ < next_stall_check_) return;
    next_stall_check_ = Clock::time_point::max();
    for (auto& [id, c] : connections_) {
        if (c.dead || !c.half_way()) continue;
        if (now_ - c.last_progress >= options_.stall_limit) {
            kill(c);
        } else {
            next_stall_check_ = now_ + options_.stall_limit / 4;
        }
    }
}

void Server::send_output(Connection& c) {
    for (uint64_t moved = 0; c.sending();) {
        if (moved >= kSendTurn) return;
        Reply::Chunk& chunk = c.output[c.output_index];
        const uint64_t text = chunk.bytes.size();
        ssize_t sent = 0;
        if (c.output_sent < text) {
            const bool more = chunk.file.length > 0 || c.output_index + 1 < c.output.size();
            sent = ::send(c.fd.get(), chunk.bytes.data() + c.output_sent, text - c.output_sent,
                          MSG_NOSIGNAL | (more ? MSG_MORE : 0));
        } else if (const uint64_t done = c.output_sent - text; done < chunk.file.length) {
            auto position = static_cast<off_t>(chunk.file.position + done);
            sent = ::sendfile(c.fd.get(), chunk.file.fd, &position, std::min(chunk.file.length - done, kSendfileChunk));
            if (sent == 0) return kill(c);  // the file is shorter than promised
        } else {
            chunk = {};  // lets go of the file
            ++c.output_index;
            c.output_sent = 0;
            continue;
        }
        if (sent < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) kill(c);
            return;
        }
        c.output_sent += static_cast<uint64_t>(sent);
        moved += static_cast<uint64_t>(sent);
        c.last_progress = now_;
    }
    c.output.clear();
    c.output_index = 0;
}

void Server::update_interest(Connection& c) {
    uint32_t wanted = 0;
    if (!c.peer_done && c.unread() < input_limit(c)) wanted |= EPOLLIN;
    if (c.sending()) wanted |= EPOLLOUT;
    if (wanted == c.armed) return;
    watch(epoll_.get(), EPOLL_CTL_MOD, c.fd.get(), wanted, c.id);
    c.armed = wanted;
}

// Hangs up. The object stays until sweep(), so callers can still look at it.
void Server::kill(Connection& c) {
    if (c.dead) return;
    c.dead = true;
    c.fd.reset();  // also removes it from epoll
    c.output.clear();
    c.output_index = 0;
    release(c.input);
    c.input_used = 0;
    count_buffers(c);
    dead_.push_back(c.id);
}

void Server::sweep() {
    for (const uint64_t id : dead_) {
        const auto it = connections_.find(id);
        if (it == connections_.end() || it->second.busy) continue;  // busy: collect_finished() adds it again
        waiting_.erase(id);
        large_buffer_bytes_ -= it->second.counted_buffer_bytes;
        connections_.erase(it);
        handler_.disconnected(id);
    }
    dead_.clear();
    connection_count_ = connections_.size();
}

}  // namespace mk::net
