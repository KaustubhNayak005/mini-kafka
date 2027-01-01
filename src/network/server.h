#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/file.h"
#include "network/worker_pool.h"

namespace mk::net {

// What a handler wants sent back for one request.
struct Reply {
    struct Chunk {
        std::string bytes;
        FileSlice file;  // sent after `bytes`, straight from the file
    };
    std::vector<Chunk> chunks;

    // Set instead of `chunks` when there is nothing to say yet. Once ready() is
    // true or the time is up, the request is handled again. If that would do
    // something twice, set finish(): it then gives the answer instead. Both are
    // called from the network thread, so they must be quick and must not throw.
    struct Wait {
        std::function<bool()> ready;
        std::chrono::milliseconds limit{0};
        std::function<Reply()> finish{};
    };
    std::optional<Wait> wait;

    bool close = false;  // hang up after sending: the peer is not speaking our protocol
};

class Handler {
public:
    virtual ~Handler() = default;

    // Called from a worker thread with one frame (without its size). Requests
    // from one connection are handled one at a time, in order. Must not throw.
    // May only return Reply::wait if `may_wait` is true.
    virtual Reply handle(uint64_t connection, std::string_view frame, bool may_wait) = 0;

    // The connection is gone and no handle() call for it is running.
    virtual void disconnected(uint64_t connection) = 0;
};

struct ServerOptions {
    std::string host = "127.0.0.1";
    uint16_t port = 9092;  // 0 picks a free one
    size_t workers = 4;
    uint32_t max_frame_bytes = 32 * 1024 * 1024;
    size_t max_connections = 10'000;
    // For large requests of all clients together. If it is not enough, the
    // client with the largest unfinished request is cut off.
    size_t max_buffer_bytes = 512 * 1024 * 1024;
    // How long a client may stand still in the middle of sending a request or
    // of taking an answer. Such a client holds on to memory and to files that
    // may be waiting to be deleted. An idle one may stay as long as it likes.
    std::chrono::milliseconds stall_limit{60'000};
};

// One thread watches every connection with epoll and never blocks. It hands
// complete requests to the worker threads and sends their replies.
class Server {
public:
    // Opens the port. Also makes the process ignore SIGPIPE, because sendfile()
    // has no other way to survive a client that hangs up.
    Server(ServerOptions options, Handler& handler);
    ~Server();
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    uint16_t port() const { return port_; }

    void run();   // returns after stop()
    void stop();  // safe from any thread and from a signal handler
    void wake();  // safe from any thread: check the waiting requests again

    size_t connection_count() const { return connection_count_.load(); }
    // Memory in use for requests too large to keep a buffer around for.
    size_t large_buffer_bytes() const { return large_buffer_bytes_.load(); }

private:
    using Clock = std::chrono::steady_clock;

    struct Connection {
        uint64_t id = 0;
        UniqueFd fd;
        std::string input;
        size_t input_used = 0;  // bytes at the front that are already handled
        std::string frame_buffer;
        std::string_view frame;           // the request being handled, a part of frame_buffer
        size_t counted_buffer_bytes = 0;  // its share of large_buffer_bytes_
        std::vector<Reply::Chunk> output;
        size_t output_index = 0;      // chunk being sent
        uint64_t output_sent = 0;     // bytes of it already gone
        std::function<bool()> ready;  // set while waiting
        std::function<Reply()> finish;
        Clock::time_point deadline;
        Clock::time_point last_progress;
        uint32_t armed = 0;  // what epoll is watching for
        bool busy = false;   // a worker has `frame`
        bool peer_done = false;
        bool close_after_send = false;
        bool dead = false;

        size_t unread() const { return input.size() - input_used; }
        bool sending() const { return output_index < output.size(); }
        bool half_way() const { return !busy && !ready && (sending() || unread() > 0); }
        void drop_input();
    };

    struct Finished {
        uint64_t connection;
        Reply reply;
    };

    void accept_new();
    void pause_accepting();
    void on_event(Connection& c, uint32_t events);
    void receive(Connection& c);
    void start_next(Connection& c);
    void dispatch(Connection& c, bool may_wait);
    void collect_finished();
    void take_reply(Connection& c, Reply reply);
    void send_output(Connection& c);
    void check_waiting();
    void check_stalled();
    void after_step(Connection& c);
    void count_buffers(Connection& c);
    bool cut_off_largest();
    void update_interest(Connection& c);
    void kill(Connection& c);
    void sweep();
    size_t input_limit(const Connection& c) const;
    int timeout_ms() const;
    void signal_loop();

    const ServerOptions options_;
    Handler& handler_;
    uint16_t port_ = 0;
    UniqueFd listener_;
    UniqueFd epoll_;
    UniqueFd wakeup_;

    // Only the network thread touches these.
    std::unordered_map<uint64_t, Connection> connections_;
    std::unordered_set<uint64_t> waiting_;
    std::vector<uint64_t> dead_;
    std::optional<Clock::time_point> accept_again_;
    Clock::time_point next_deadline_ = Clock::time_point::max();
    Clock::time_point next_stall_check_ = Clock::time_point::max();
    Clock::time_point now_;  // when this round of the loop started
    uint64_t next_id_ = 16;  // smaller numbers mark the listener and the wake-up
    std::vector<char> scratch_;

    std::mutex finished_mutex_;
    std::vector<Finished> finished_;
    std::atomic<bool> stopping_{false};
    std::atomic<bool> recheck_waiting_{false};
    std::atomic<size_t> connection_count_{0};
    std::atomic<size_t> large_buffer_bytes_{0};

    WorkerPool workers_;  // last, so that its threads end before the rest goes away
};

}  // namespace mk::net
