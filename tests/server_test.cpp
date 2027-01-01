#include "network/server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <functional>
#include <future>
#include <map>

#include "common/bytes.h"
#include "test_util.h"

using namespace mk;
using namespace mk::net;
using namespace mk::test;
using namespace std::chrono_literals;

namespace {

std::string frame_of(std::string_view body) {
    ByteWriter w;
    w.bytes(body);
    return w.take();
}

// Understands a few words, enough to exercise everything the server can do.
class ToyHandler : public Handler {
public:
    explicit ToyHandler(const std::filesystem::path& file)
        : file_(std::make_shared<UniqueFd>(open_file(file, O_RDONLY))) {}

    Reply handle(uint64_t connection, std::string_view frame, bool may_wait) override {
        ++handled;
        {
            std::lock_guard lock(mutex_);
            EXPECT_FALSE(active_[connection]) << "two requests of one connection at the same time";
            active_[connection] = true;
        }
        Reply reply = answer(frame, may_wait);
        std::lock_guard lock(mutex_);
        active_[connection] = false;
        return reply;
    }

    void disconnected(uint64_t connection) override {
        std::lock_guard lock(mutex_);
        EXPECT_FALSE(active_[connection]) << "disconnected while a request was running";
        active_.erase(connection);
        ++gone;
    }

    std::atomic<int> handled{0};
    std::atomic<int> gone{0};
    std::atomic<int> saved{0};
    std::atomic<bool> data_ready{false};
    std::function<void()> before_waiting;  // runs after the handler has found nothing

private:
    Reply answer(std::string_view frame, bool may_wait) {
        Reply reply;
        if (frame == "slow") std::this_thread::sleep_for(100ms);
        if (frame == "bye") reply.close = true;
        if (frame.starts_with("wait") && !data_ready && may_wait) {
            if (before_waiting) before_waiting();
            reply.wait = Reply::Wait{[this] { return data_ready.load(); }, frame == "wait" ? 5000ms : 80ms};
            return reply;
        }
        if (frame.starts_with("save")) {
            // Like a produce request: must not be handled a second time.
            ++saved;
            reply.wait = Reply::Wait{[this] { return data_ready.load(); }, frame == "save" ? 5000ms : 80ms,
                                     [this] {
                                         Reply late;
                                         late.chunks.push_back({frame_of(data_ready ? "confirmed" : "too late"), {}});
                                         return late;
                                     }};
            return reply;
        }
        if (frame == "file") {
            // "[" + part of the file + "|" + another part + "]", as one frame
            const uint64_t size = file_size(file_->get());
            ByteWriter w;
            w.num(static_cast<uint32_t>(size + 3 + 4));
            w.raw("[");
            reply.chunks.push_back({w.take(), {file_, file_->get(), 0, size}});
            reply.chunks.push_back({"|", {file_, file_->get(), 10, 4}});
            reply.chunks.push_back({"]", {}});
            return reply;
        }
        if (frame == "download") {  // about 6 GB
            for (int i = 0; i < 20'000; ++i) reply.chunks.push_back({"", {file_, file_->get(), 0, 300'000}});
            return reply;
        }
        reply.chunks.push_back({frame_of("echo:" + std::string(frame)), {}});
        return reply;
    }

    std::shared_ptr<UniqueFd> file_;
    std::mutex mutex_;
    std::map<uint64_t, bool> active_;
};

class Peer {
public:
    explicit Peer(uint16_t port) : fd_(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)) {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(fd_.get(), reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) throw_errno("connect");
        const timeval limit{10, 0};
        ::setsockopt(fd_.get(), SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof limit);
    }

    void send(std::string_view data) {
        while (!data.empty()) {
            const ssize_t sent = ::send(fd_.get(), data.data(), data.size(), MSG_NOSIGNAL);
            if (sent <= 0) return;  // the server hung up; receive() will show it
            data.remove_prefix(static_cast<size_t>(sent));
        }
    }

    // The body of the next frame, or "<closed>".
    std::string receive() {
        std::string size = exactly(4);
        return size.size() < 4 ? "<closed>" : exactly(load_le<uint32_t>(size.data()));
    }

    std::string ask(std::string_view body) {
        send(frame_of(body));
        return receive();
    }

    // Takes in up to `size` bytes as fast as possible without looking at them.
    void discard(uint64_t size, const std::atomic<bool>& stop) {
        while (size > 0 && !stop) {
            const ssize_t got = ::recv(fd_.get(), nullptr, std::min<uint64_t>(size, 1 << 20), MSG_TRUNC);
            if (got <= 0) return;
            size -= static_cast<uint64_t>(got);
        }
    }

    void finish_sending() { ::shutdown(fd_.get(), SHUT_WR); }
    void hang_up() { fd_.reset(); }

private:
    std::string exactly(size_t size) {
        std::string out(size, '\0');
        size_t have = 0;
        while (have < size) {
            const ssize_t got = ::recv(fd_.get(), out.data() + have, size - have, 0);
            if (got <= 0) break;
            have += static_cast<size_t>(got);
        }
        out.resize(have);
        return out;
    }

    UniqueFd fd_;
};

class ServerTest : public testing::Test {
protected:
    ServerTest() {
        for (int i = 0; i < 300'000; ++i) contents_ += static_cast<char>('a' + i % 26);
        write_file(dir_.path() / "data", contents_);
        handler_ = std::make_unique<ToyHandler>(dir_.path() / "data");
    }
    ~ServerTest() override { stop(); }

    Server& start(ServerOptions options = {}) {
        options.port = 0;
        server_ = std::make_unique<Server>(options, *handler_);
        thread_ = std::thread([this] { server_->run(); });
        return *server_;
    }

    void stop() {
        if (!thread_.joinable()) return;
        server_->stop();
        thread_.join();
    }

    TempDir dir_;
    std::string contents_;
    std::unique_ptr<ToyHandler> handler_;
    std::unique_ptr<Server> server_;
    std::thread thread_;
};

double cpu_seconds() {
    timespec t{};
    ::clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t);
    return static_cast<double>(t.tv_sec) + static_cast<double>(t.tv_nsec) / 1e9;
}

}  // namespace

TEST_F(ServerTest, AnswersInOrder) {
    Peer peer(start().port());
    EXPECT_EQ(peer.ask("one"), "echo:one");
    EXPECT_EQ(peer.ask(""), "echo:");
    EXPECT_EQ(peer.ask("three"), "echo:three");
}

TEST_F(ServerTest, RequestArrivingOneByteAtATime) {
    Peer peer(start().port());
    for (const char c : frame_of("slowly does it")) peer.send({&c, 1});
    EXPECT_EQ(peer.receive(), "echo:slowly does it");
}

TEST_F(ServerTest, ManyRequestsInOnePacketKeepTheirOrder) {
    Peer peer(start().port());
    std::string all;
    for (int i = 0; i < 500; ++i) all += frame_of(std::to_string(i));
    peer.send(all);
    for (int i = 0; i < 500; ++i) EXPECT_EQ(peer.receive(), "echo:" + std::to_string(i));
}

TEST_F(ServerTest, LargeFramesBothWays) {
    Peer peer(start().port());
    const std::string big(5'000'000, 'x');
    EXPECT_EQ(peer.ask(big), "echo:" + big);
    EXPECT_EQ(peer.ask("small"), "echo:small");
}

TEST_F(ServerTest, LargeAndSmallRequestsInOneGo) {
    Peer peer(start().port());
    std::string all;
    std::vector<std::string> bodies;
    for (const size_t size : {10, 70'000, 0, 65'536, 65'537, 300'000, 5, 1'000'000, 200, 64'000, 64'000, 64'000}) {
        bodies.emplace_back(size, static_cast<char>('a' + bodies.size()));
        all += frame_of(bodies.back());
    }
    std::thread sender([&] { peer.send(all); });
    for (const std::string& body : bodies) EXPECT_TRUE(peer.receive() == "echo:" + body) << body.size();
    sender.join();
}

TEST_F(ServerTest, IdleClientsKeepNoLargeBuffers) {
    Server& server = start();
    std::vector<std::unique_ptr<Peer>> peers;
    for (int i = 0; i < 5; ++i) {
        peers.push_back(std::make_unique<Peer>(server.port()));
        for (const size_t size : {3'000'000, 100'000, 65'000}) {
            EXPECT_EQ(peers.back()->ask(std::string(size, 'x')).size(), size + 5);
        }
    }
    EXPECT_TRUE(eventually([&] { return server.large_buffer_bytes() == 0; })) << server.large_buffer_bytes();
    peers[0]->send(frame_of(std::string(3'000'000, 'x')).substr(0, 2'000'000));  // stops half way
    EXPECT_TRUE(eventually([&] { return server.large_buffer_bytes() >= 2'000'000; }));
    peers[0]->hang_up();
    EXPECT_TRUE(eventually([&] { return server.large_buffer_bytes() == 0; })) << server.large_buffer_bytes();
}

TEST_F(ServerTest, UnfinishedRequestsCannotUseUpAllMemory) {
    ServerOptions options;
    options.max_buffer_bytes = 10'000'000;
    Server& server = start(options);
    Peer small(server.port());
    EXPECT_EQ(small.ask("before"), "echo:before");
    const std::string half = frame_of(std::string(3'000'000, 'x')).substr(0, 1'500'000);
    std::vector<std::unique_ptr<Peer>> peers;
    for (int i = 0; i < 20; ++i) {
        peers.push_back(std::make_unique<Peer>(server.port()));
        peers.back()->send(half);
    }
    EXPECT_TRUE(eventually([&] { return handler_->gone >= 13; }));
    EXPECT_LE(server.large_buffer_bytes(), options.max_buffer_bytes);
    EXPECT_EQ(small.ask("after"), "echo:after");
    EXPECT_EQ(Peer(server.port()).ask(std::string(1'000'000, 'y')).size(), 1'000'005u);
}

TEST_F(ServerTest, SendsPartsOfFiles) {
    Peer peer(start().port());
    const std::string expected = "[" + contents_ + "|" + contents_.substr(10, 4) + "]";
    for (int i = 0; i < 20; ++i) ASSERT_EQ(peer.ask("file"), expected);
}

TEST_F(ServerTest, SlowReaderGetsEverythingAndDoesNotBlockOthers) {
    Server& server = start();
    Peer slow(server.port());
    for (int i = 0; i < 40; ++i) slow.send(frame_of("file"));  // 12 MB of answers nobody reads yet
    Peer other(server.port());
    EXPECT_EQ(other.ask("hello"), "echo:hello");
    for (int i = 0; i < 40; ++i) ASSERT_EQ(slow.receive().size(), contents_.size() + 7);
}

TEST_F(ServerTest, OneBusyClientDoesNotHoldUpTheOthers) {
    Server& server = start();
    Peer other(server.port());
    std::atomic<bool> stop{false};
    std::atomic<bool> finished{false};
    Peer greedy(server.port());
    greedy.send(frame_of("download"));
    std::thread download([&] {
        greedy.discard(6'000'000'000, stop);
        finished = true;
    });
    int answers = 0;
    while (!finished && answers < 100) {
        EXPECT_EQ(other.ask("hello"), "echo:hello");
        ++answers;
    }
    stop = true;
    download.join();
    EXPECT_EQ(answers, 100);
}

TEST_F(ServerTest, ClientsThatStopHalfWayAreCutOff) {
    ServerOptions options;
    options.stall_limit = 200ms;
    Server& server = start(options);
    Peer idle(server.port());
    EXPECT_EQ(idle.ask("one"), "echo:one");
    Peer waiting(server.port());
    waiting.send(frame_of("wait") + "\x05");  // the half request behind it has to wait as well
    Peer unfinished(server.port());
    unfinished.send(frame_of("never complete").substr(0, 7));
    Peer not_reading(server.port());
    not_reading.send(frame_of("download"));
    ASSERT_TRUE(eventually([&] { return server.connection_count() == 4; }));

    // Slow is fine as long as something happens.
    Peer slow(server.port());
    for (const char c : frame_of("slow but steady")) {
        slow.send({&c, 1});
        std::this_thread::sleep_for(30ms);
    }
    EXPECT_EQ(slow.receive(), "echo:slow but steady");

    EXPECT_EQ(unfinished.receive(), "<closed>");
    EXPECT_TRUE(eventually([&] { return handler_->gone == 2; }));
    EXPECT_EQ(idle.ask("two"), "echo:two");
    handler_->data_ready = true;
    server.wake();
    EXPECT_EQ(waiting.receive(), "echo:wait");

    const double before = cpu_seconds();
    std::this_thread::sleep_for(300ms);
    EXPECT_LT(cpu_seconds() - before, 0.15) << "the server must not spin while it waits for them";
}

TEST_F(ServerTest, OversizedFrameIsCutOffAtOnce) {
    ServerOptions options;
    options.max_frame_bytes = 1000;
    Server& server = start(options);
    Peer peer(server.port());
    EXPECT_EQ(peer.ask(std::string(995, 'x')).size(), 1000u);
    ByteWriter w;
    w.num<uint32_t>(1001);
    peer.send(w.view());
    EXPECT_EQ(peer.receive(), "<closed>");
    EXPECT_EQ(Peer(server.port()).ask("still here"), "echo:still here");
}

TEST_F(ServerTest, HandlerCanHangUpAfterAnswering) {
    Peer peer(start().port());
    EXPECT_EQ(peer.ask("bye"), "echo:bye");
    EXPECT_EQ(peer.receive(), "<closed>");
}

TEST_F(ServerTest, AnswersAClientThatHasFinishedSending) {
    Peer peer(start().port());
    peer.send(frame_of("slow") + frame_of("two") + "\x05");  // ends with half a frame
    peer.finish_sending();
    EXPECT_EQ(peer.receive(), "echo:slow");
    EXPECT_EQ(peer.receive(), "echo:two");
    EXPECT_EQ(peer.receive(), "<closed>");
}

TEST_F(ServerTest, WaitingRequestIsAnsweredWhenDataArrives) {
    Server& server = start();
    Peer peer(server.port());
    peer.send(frame_of("wait"));
    ASSERT_TRUE(eventually([&] { return handler_->handled == 1; }));
    std::this_thread::sleep_for(30ms);
    EXPECT_EQ(handler_->handled, 1);
    const auto start_time = std::chrono::steady_clock::now();
    handler_->data_ready = true;
    server.wake();
    EXPECT_EQ(peer.receive(), "echo:wait");
    EXPECT_LT(std::chrono::steady_clock::now() - start_time, 2s);
}

TEST_F(ServerTest, WaitingRequestIsAnsweredWhenTimeIsUp) {
    Peer peer(start().port());
    const auto start_time = std::chrono::steady_clock::now();
    EXPECT_EQ(peer.ask("wait briefly"), "echo:wait briefly");
    EXPECT_GE(std::chrono::steady_clock::now() - start_time, 80ms);
}

// The handler has looked and found nothing, then the data arrives, and its
// wake-up finds nobody waiting yet.
TEST_F(ServerTest, DataArrivingJustBeforeTheWaitStartsIsNotMissed) {
    Server& server = start();
    handler_->before_waiting = [&] {
        handler_->data_ready = true;
        server.wake();
        std::this_thread::sleep_for(50ms);  // the network thread deals with the wake-up
    };
    Peer peer(server.port());
    const auto start_time = std::chrono::steady_clock::now();
    EXPECT_EQ(peer.ask("wait"), "echo:wait");
    EXPECT_LT(std::chrono::steady_clock::now() - start_time, 3s);
}

// A request that has changed something must not be handled again after waiting.
TEST_F(ServerTest, WaitingRequestCanBeFinishedInsteadOfHandledAgain) {
    Server& server = start();
    Peer peer(server.port());
    EXPECT_EQ(peer.ask("save briefly"), "too late");
    peer.send(frame_of("save") + frame_of("next"));
    ASSERT_TRUE(eventually([&] { return handler_->saved == 2; }));
    std::this_thread::sleep_for(30ms);
    EXPECT_EQ(handler_->handled, 2) << "the next request has to wait its turn";
    handler_->data_ready = true;
    server.wake();
    EXPECT_EQ(peer.receive(), "confirmed");
    EXPECT_EQ(peer.receive(), "echo:next");
    EXPECT_EQ(handler_->saved, 2);
    EXPECT_EQ(handler_->handled, 3);

    // The request itself is no longer needed while it waits.
    handler_->data_ready = false;
    Peer large(server.port());
    large.send(frame_of("save" + std::string(5'000'000, 'x')));
    ASSERT_TRUE(eventually([&] { return handler_->saved == 3; }));
    EXPECT_TRUE(eventually([&] { return server.large_buffer_bytes() == 0; }, 60ms));
    EXPECT_EQ(large.receive(), "too late");
}

TEST_F(ServerTest, WorkersAreFreeWhileRequestsWait) {
    ServerOptions options;
    options.workers = 2;
    Server& server = start(options);
    std::vector<std::unique_ptr<Peer>> waiting;
    for (int i = 0; i < 20; ++i) {
        waiting.push_back(std::make_unique<Peer>(server.port()));
        waiting.back()->send(frame_of("save"));
    }
    ASSERT_TRUE(eventually([&] { return handler_->saved == 20; }));
    Peer other(server.port());
    EXPECT_EQ(other.ask("hello"), "echo:hello");
    handler_->data_ready = true;
    server.wake();
    for (const auto& peer : waiting) EXPECT_EQ(peer->receive(), "confirmed");
}

TEST_F(ServerTest, ClientLeavingWhileWaitingDoesNotLeaveTheServerSpinning) {
    Server& server = start();
    {
        Peer peer(server.port());
        peer.send(frame_of("wait briefly"));
        ASSERT_TRUE(eventually([&] { return handler_->handled == 1; }));
    }
    ASSERT_TRUE(eventually([&] { return handler_->gone == 1; }));
    std::this_thread::sleep_for(100ms);  // past the deadline of the request that left
    const double before = cpu_seconds();
    std::this_thread::sleep_for(400ms);
    EXPECT_LT(cpu_seconds() - before, 0.2);
    EXPECT_EQ(handler_->handled, 1);
}

TEST_F(ServerTest, DisconnectsAreReportedOnceEvenDuringARequest) {
    Server& server = start();
    {
        Peer busy(server.port());
        busy.send(frame_of("slow") + frame_of("never read"));
        Peer idle(server.port());
        ASSERT_TRUE(eventually([&] { return handler_->handled == 1 && server.connection_count() == 2; }));
    }
    EXPECT_TRUE(eventually([&] { return handler_->gone == 2; }));
    EXPECT_TRUE(eventually([&] { return server.connection_count() == 0; }));
    std::this_thread::sleep_for(20ms);
    EXPECT_EQ(handler_->gone, 2);
}

TEST_F(ServerTest, ConnectionLimit) {
    ServerOptions options;
    options.max_connections = 2;
    Server& server = start(options);
    Peer a(server.port());
    Peer b(server.port());
    EXPECT_EQ(a.ask("a"), "echo:a");
    EXPECT_EQ(b.ask("b"), "echo:b");
    Peer refused(server.port());
    EXPECT_EQ(refused.ask("c"), "<closed>");
    a.hang_up();
    ASSERT_TRUE(eventually([&] { return server.connection_count() == 1; }));
    EXPECT_EQ(Peer(server.port()).ask("d"), "echo:d");
}

TEST_F(ServerTest, ManyClientsAtOnce) {
    Server& server = start();
    std::vector<std::future<int>> clients;
    for (int c = 0; c < 64; ++c) {
        clients.push_back(std::async(std::launch::async, [&, c] {
            Peer peer(server.port());
            int right = 0;
            for (int i = 0; i < 100; ++i) {
                const std::string text = std::to_string(c) + "/" + std::to_string(i);
                right += peer.ask(text) == "echo:" + text;
            }
            return right;
        }));
    }
    for (auto& client : clients) EXPECT_EQ(client.get(), 100);
}

TEST_F(ServerTest, StopFinishesTheRunningRequest) {
    Peer peer(start().port());
    peer.send(frame_of("slow"));
    ASSERT_TRUE(eventually([&] { return handler_->handled == 1; }));
    stop();
    EXPECT_EQ(peer.receive(), "echo:slow");
    EXPECT_EQ(peer.receive(), "<closed>");
    EXPECT_EQ(handler_->gone, 1);
}

TEST_F(ServerTest, PortInUseIsAClearError) {
    Server& server = start();
    ServerOptions options;
    options.port = server.port();
    try {
        const Server second(options, *handler_);
        FAIL() << "expected an error";
    } catch (const Error& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("Address already in use"));
    }
}

// The connections that exist go on, and new ones are only delayed.
TEST_F(ServerTest, RunningOutOfFileDescriptorsOnlyDelaysNewClients) {
    const uint16_t port = start().port();
    Peer old(port);
    ASSERT_EQ(old.ask("before"), "echo:before");

    UniqueFd late(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    rlimit usual{};
    ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &usual), 0);
    rlimit none = usual;
    none.rlim_cur = 1;  // what is open stays open, but nothing new can be opened
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &none), 0);
    const int connected = ::connect(late.get(), reinterpret_cast<sockaddr*>(&address), sizeof address);
    const double cpu_before = cpu_seconds();
    std::this_thread::sleep_for(300ms);
    const double cpu = cpu_seconds() - cpu_before;
    const size_t accepted = server_->connection_count();
    const std::string answer = old.ask("meanwhile");
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &usual), 0);

    EXPECT_EQ(connected, 0);  // Linux completes the connection, the server cannot take it yet
    EXPECT_EQ(accepted, 1u);
    EXPECT_EQ(answer, "echo:meanwhile");
    EXPECT_LT(cpu, 0.15) << "the server tried again and again without a break";

    const std::string frame = frame_of("after");
    ASSERT_EQ(::send(late.get(), frame.data(), frame.size(), MSG_NOSIGNAL), static_cast<ssize_t>(frame.size()));
    const timeval limit{10, 0};
    ::setsockopt(late.get(), SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof limit);
    std::string got(4 + 10, '\0');
    ASSERT_EQ(::recv(late.get(), got.data(), got.size(), MSG_WAITALL), static_cast<ssize_t>(got.size()));
    EXPECT_EQ(got, frame_of("echo:after"));
}
