// minikafka-experiments: what do the design decisions bring?
//
// Each experiment compares one decision with the simpler alternative, or turns
// one knob, and keeps everything else the same. docs/EVALUATION.md discusses
// the results. Output is CSV, one line per measurement.

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <exception>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "broker/broker.h"
#include "client/client.h"
#include "common/bytes.h"
#include "network/server.h"
#include "protocol/messages.h"
#include "storage/log.h"

namespace {
std::atomic<uint64_t> g_flushes{0};
bool g_copy_instead_of_sendfile = false;
}  // namespace

// Counts the flushes that the storage code asks for.
extern "C" int fdatasync(int fd) {
    ++g_flushes;
    return static_cast<int>(::syscall(SYS_fdatasync, fd));
}

// Takes the place of sendfile() in the whole program, so that the server can be
// measured with and without it while everything else stays the same.
extern "C" ssize_t sendfile(int out, int in, off_t* position, size_t count) noexcept {
    if (!g_copy_instead_of_sendfile) return ::syscall(SYS_sendfile, out, in, position, count);
    static char buffer[64 * 1024];  // only the network thread comes here
    size_t total = 0;
    while (total < count) {
        const ssize_t got = ::pread(in, buffer, std::min(count - total, sizeof buffer), *position);
        if (got <= 0) return total > 0 ? static_cast<ssize_t>(total) : got;
        const ssize_t sent = ::send(out, buffer, static_cast<size_t>(got), MSG_NOSIGNAL);
        if (sent < 0) return total > 0 ? static_cast<ssize_t>(total) : -1;
        *position += sent;
        total += static_cast<size_t>(sent);
        if (sent < got) break;
    }
    return static_cast<ssize_t>(total);
}

namespace {

using namespace mk;
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr int kRuns = 3;
constexpr auto kRunTime = 1000ms;
constexpr uint64_t kMegabyte = 1024 * 1024;

double seconds(Clock::duration time) {
    return std::chrono::duration<double>(time).count();
}

// The value that `share` of the samples do not exceed.
double percentile(std::vector<double>& samples, double share) {
    if (samples.empty()) return 0;
    const auto rank = static_cast<size_t>(std::ceil(share * static_cast<double>(samples.size())));
    const auto at = samples.begin() + static_cast<std::ptrdiff_t>(std::clamp<size_t>(rank, 1, samples.size()) - 1);
    std::nth_element(samples.begin(), at, samples.end());
    return *at;
}

std::vector<Record> messages(size_t count, size_t size) {
    Record record;
    record.value.assign(size, 'x');
    return std::vector<Record>(count, record);
}

// Starts the threads, waits for all of them and passes on the first failure.
void run_threads(size_t count, const std::function<void(size_t)>& work) {
    std::mutex mutex;
    std::exception_ptr failure;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < count; ++i) {
        threads.emplace_back([&, i] {
            try {
                work(i);
            } catch (...) {
                std::lock_guard lock(mutex);
                if (!failure) failure = std::current_exception();
            }
        });
    }
    for (std::thread& thread : threads) thread.join();
    if (failure) std::rethrow_exception(failure);
}

// An empty folder that is deleted again at the end.
class Folder {
public:
    explicit Folder(const fs::path& parent) {
        std::string pattern = (parent / "minikafka-experiment-XXXXXX").string();
        if (::mkdtemp(pattern.data()) == nullptr) throw_errno("create a folder in " + parent.string());
        path_ = pattern;
    }
    ~Folder() {
        std::error_code ignored;
        fs::remove_all(path_, ignored);
    }
    Folder(const Folder&) = delete;
    Folder& operator=(const Folder&) = delete;

    const fs::path& path() const { return path_; }

private:
    fs::path path_;
};

// 1. Group commit: do writers that arrive together really share a flush? The
//    alternative is a log where every append flushes for itself.
void group_commit(const fs::path& parent) {
    std::puts("run,writers,mode,appends_per_s,appends_per_flush,p50_ms,p99_ms");
    for (int run = 1; run <= kRuns; ++run) {
        for (const size_t writers : {1, 2, 4, 8, 16, 32, 64}) {
            for (const bool shared : {false, true}) {
                const Folder folder(parent);
                Log log(folder.path(), LogOptions{});
                std::mutex one_at_a_time;
                std::mutex mutex;
                std::vector<double> latencies;
                const uint64_t flushes_before = g_flushes;
                const Clock::time_point start = Clock::now();
                run_threads(writers, [&](size_t) {
                    std::vector<double> mine;
                    while (Clock::now() - start < kRunTime) {
                        std::vector<Record> message = messages(1, 100);
                        const Clock::time_point before = Clock::now();
                        if (shared) {
                            log.append(message);
                        } else {
                            std::lock_guard lock(one_at_a_time);
                            log.append(message);
                        }
                        mine.push_back(seconds(Clock::now() - before) * 1000);
                    }
                    std::lock_guard lock(mutex);
                    latencies.insert(latencies.end(), mine.begin(), mine.end());
                });
                const auto appends = static_cast<double>(latencies.size());
                const auto flushes = static_cast<double>(g_flushes - flushes_before);
                std::printf("%d,%zu,%s,%.0f,%.2f,%.3f,%.3f\n", run, writers, shared ? "shared" : "separate",
                            appends / seconds(Clock::now() - start), appends / flushes, percentile(latencies, 0.5),
                            percentile(latencies, 0.99));
                std::fflush(stdout);
            }
        }
    }
}

net::Server* g_server = nullptr;  // only set in the broker process

// A broker in a process of its own, so that its CPU time can be told apart
// from that of the clients.
class BrokerProcess {
public:
    BrokerProcess(const fs::path& dir, FsyncMode fsync, bool copy_instead_of_sendfile = false)
        : BrokerProcess(options_for(dir, fsync), copy_instead_of_sendfile) {}
    explicit BrokerProcess(const BrokerOptions& broker, bool copy_instead_of_sendfile = false) {
        int ends[2];
        if (::pipe2(ends, O_CLOEXEC) != 0) throw_errno("pipe");
        const UniqueFd from(ends[0]);
        UniqueFd to(ends[1]);
        pid_ = ::fork();
        if (pid_ < 0) throw_errno("fork");
        if (pid_ == 0) {
            try {
                g_copy_instead_of_sendfile = copy_instead_of_sendfile;
                serve(broker, to.get());
            } catch (const std::exception& e) {
                std::cerr << "broker: " << e.what() << '\n';
                ::_exit(1);
            }
            ::_exit(0);
        }
        to.reset();
        if (::read(from.get(), &options_.port, sizeof options_.port) != sizeof options_.port) {
            throw std::runtime_error("the broker did not start");
        }
    }
    ~BrokerProcess() {
        ::kill(pid_, SIGTERM);
        ::waitpid(pid_, nullptr, 0);
    }
    BrokerProcess(const BrokerProcess&) = delete;
    BrokerProcess& operator=(const BrokerProcess&) = delete;

    static BrokerOptions options_for(const fs::path& dir, FsyncMode fsync) {
        BrokerOptions options;
        options.data_dir = dir;
        options.log.fsync = fsync;
        return options;
    }

    client::ClientOptions client() const { return options_; }

    double cpu_seconds() const {
        clockid_t clock{};
        timespec time{};
        if (::clock_getcpuclockid(pid_, &clock) != 0 || ::clock_gettime(clock, &time) != 0) throw_errno("CPU time");
        return static_cast<double>(time.tv_sec) + static_cast<double>(time.tv_nsec) / 1e9;
    }

private:
    static void serve(const BrokerOptions& options, int ready) {
        Broker broker(options);
        net::ServerOptions network;
        network.port = 0;
        net::Server server(network, broker);
        broker.set_wake([&server] { server.wake(); });
        g_server = &server;
        ::signal(SIGTERM, [](int) { g_server->stop(); });
        const uint16_t port = server.port();
        if (::write(ready, &port, sizeof port) != sizeof port) throw_errno("report the port");
        server.run();
    }

    pid_t pid_ = -1;
    client::ClientOptions options_;
};

// Asks for messages and throws the answers away, as cheaply as possible.
class Downloader {
public:
    explicit Downloader(const client::ClientOptions& broker) : fd_(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)) {
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(broker.port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(fd_.get(), reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) throw_errno("connect");
        const int on = 1;
        ::setsockopt(fd_.get(), IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    }

    // Returns the size of the answer.
    uint64_t fetch(const protocol::FetchRequest& request) {
        const std::string frame = protocol::request_frame(1, request);
        if (::send(fd_.get(), frame.data(), frame.size(), MSG_NOSIGNAL) != static_cast<ssize_t>(frame.size())) {
            throw_errno("send");
        }
        char size_bytes[sizeof(uint32_t)];
        receive(size_bytes, sizeof size_bytes, 0);
        const uint64_t size = load_le<uint32_t>(size_bytes);
        receive(nullptr, size, MSG_TRUNC);  // drops the data without copying it
        return size;
    }

private:
    void receive(char* to, uint64_t size, int flags) {
        while (size > 0) {
            const ssize_t got = ::recv(fd_.get(), to, size, flags);
            if (got <= 0) throw std::runtime_error("the broker hung up");
            size -= static_cast<uint64_t>(got);
            if (to != nullptr) to += got;
        }
    }

    UniqueFd fd_;
};

// A new follower looks for topics twice a second. Measuring starts after that.
void wait_until_it_copies(const BrokerProcess& follower, uint32_t partitions) {
    client::Client client(follower.client());
    const Clock::time_point deadline = Clock::now() + 10s;
    while (true) {
        try {
            if (client.describe_topic("data").config.partitions == partitions) break;
        } catch (const Error&) {
            if (Clock::now() > deadline) throw;
        }
        std::this_thread::sleep_for(5ms);
    }
    std::this_thread::sleep_for(50ms);  // its first request to the leader
}

// 2. Zero copy: what does sendfile() save compared to reading the file and
//    sending the bytes?
void zero_copy(const fs::path& parent) {
    constexpr uint64_t kMessages = 256'000;  // of 1 KB, all of it in Linux's memory
    constexpr size_t kConsumers = 2;
    std::puts("run,fetch_kb,mode,gb_per_s,broker_cpu_s_per_gb");
    const Folder folder(parent);
    {
        const BrokerProcess broker(folder.path(), FsyncMode::kNever);
        client::Client client(broker.client());
        client.create_topic("data");
        for (uint64_t sent = 0; sent < kMessages; sent += 1000) client.produce("data", 0, messages(1000, 1000));
    }
    for (int run = 1; run <= kRuns; ++run) {
        for (const uint32_t kilobytes : {4, 16, 64, 256, 1024, 4096}) {
            for (const bool copy : {true, false}) {
                const BrokerProcess broker(folder.path(), FsyncMode::kNever, copy);
                client::Client(broker.client()).ping();
                std::atomic<uint64_t> bytes{0};
                const double cpu_before = broker.cpu_seconds();
                const Clock::time_point start = Clock::now();
                run_threads(kConsumers, [&](size_t consumer) {
                    Downloader download(broker.client());
                    protocol::FetchRequest request;
                    request.topic = "data";
                    request.max_bytes = kilobytes * 1024;
                    request.positions.push_back({0, consumer * kMessages / kConsumers});
                    while (Clock::now() - start < kRunTime) {
                        bytes += download.fetch(request);
                        uint64_t& offset = request.positions[0].offset;
                        offset += kilobytes;  // about one message per KB
                        if (offset + kilobytes >= kMessages) offset = 0;
                    }
                });
                const double took = seconds(Clock::now() - start);
                const double gigabytes = static_cast<double>(bytes) / 1e9;
                std::printf("%d,%u,%s,%.3f,%.4f\n", run, kilobytes, copy ? "copy" : "sendfile", gigabytes / took,
                            (broker.cpu_seconds() - cpu_before) / gigabytes);
                std::fflush(stdout);
            }
        }
    }
}

// 3. Batches: how much faster do producers get when they send more at once?
void batches(const fs::path& parent) {
    constexpr uint32_t kProducers = 4;
    std::puts("run,batch,fsync,messages_per_s");
    for (int run = 1; run <= kRuns; ++run) {
        for (const size_t batch : {1, 10, 100, 1000, 10'000}) {
            for (const FsyncMode fsync : {FsyncMode::kAlways, FsyncMode::kNever}) {
                const Folder folder(parent);
                const BrokerProcess broker(folder.path(), fsync);
                protocol::TopicConfig config;
                config.partitions = kProducers;
                client::Client(broker.client()).create_topic("data", config);
                std::atomic<uint64_t> confirmed{0};
                const Clock::time_point start = Clock::now();
                run_threads(kProducers, [&](size_t producer) {
                    client::Client client(broker.client());
                    while (Clock::now() - start < kRunTime) {
                        client.produce("data", static_cast<uint32_t>(producer), messages(batch, 100));
                        confirmed += batch;
                    }
                });
                std::printf("%d,%zu,%s,%.0f\n", run, batch, std::string(fsync_mode_name(fsync)).c_str(),
                            static_cast<double>(confirmed) / seconds(Clock::now() - start));
                std::fflush(stdout);
            }
        }
    }
}

uint64_t size_of_files(const fs::path& dir, const std::string& extension) {
    uint64_t total = 0;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() == extension) total += entry.file_size();
    }
    return total;
}

// Writes `bytes` of records with 100-byte messages.
void fill(const fs::path& dir, LogOptions options, uint64_t bytes) {
    options.fsync = FsyncMode::kNever;
    Log log(dir, options);
    while (size_of_files(dir, ".log") < bytes) {
        for (int i = 0; i < 10; ++i) {
            std::vector<Record> batch = messages(1000, 100);
            log.append(batch);
        }
    }
    log.flush();
}

// 4. Sparse index: how far apart can the entries be before finding a message
//    gets slow?
void sparse_index(const fs::path& parent) {
    std::puts("run,index_every_bytes,index_mb_per_gb,lookup_p50_us,lookup_p99_us");
    for (int run = 1; run <= kRuns; ++run) {
        for (const uint32_t interval : {256u, 1024u, 4096u, 16'384u, 65'536u, 262'144u, 1'048'576u}) {
            const Folder folder(parent);
            LogOptions options;
            options.index_interval_bytes = interval;
            fill(folder.path(), options, 64 * kMegabyte);
            const Log log(folder.path(), options);
            std::mt19937_64 random(static_cast<uint64_t>(run));
            std::vector<double> latencies;
            const Clock::time_point start = Clock::now();
            while (Clock::now() - start < kRunTime / 2) {
                const uint64_t offset = random() % log.end_offset();
                const Clock::time_point before = Clock::now();
                log.read(offset, 1);
                latencies.push_back(seconds(Clock::now() - before) * 1e6);
            }
            const auto index = static_cast<double>(size_of_files(folder.path(), ".index"));
            const auto data = static_cast<double>(size_of_files(folder.path(), ".log"));
            std::printf("%d,%u,%.4f,%.2f,%.2f\n", run, interval, index / data * 1000, percentile(latencies, 0.5),
                        percentile(latencies, 0.99));
            std::fflush(stdout);
        }
    }
}

// Makes the next read come from the disk.
void forget_files(const fs::path& dir) {
    for (const auto& entry : fs::directory_iterator(dir)) {
        const UniqueFd fd = open_file(entry.path(), O_RDONLY);
        sync_file(fd.get());
        ::posix_fadvise(fd.get(), 0, 0, POSIX_FADV_DONTNEED);
    }
}

// 5. Segments: how long does a start take after a crash, and does cutting the
//    log into segments keep that time from growing?
void recovery(const fs::path& parent) {
    std::puts("run,log_mb,mode,seconds");
    for (const uint64_t megabytes : {64, 128, 256, 512, 1024}) {
        for (const bool segments : {false, true}) {
            const Folder folder(parent);
            LogOptions options;
            if (!segments) options.segment_bytes = 2048 * kMegabyte;
            // A little less than full segments, so that the last one, which is the
            // one to check, is as large as it gets.
            fill(folder.path(), options, (megabytes - 4) * kMegabyte);
            for (int run = 1; run <= kRuns; ++run) {
                forget_files(folder.path());
                const Clock::time_point start = Clock::now();
                const Log log(folder.path(), options);
                std::printf("%d,%llu,%s,%.4f\n", run, static_cast<unsigned long long>(megabytes),
                            segments ? "segments" : "one-file", seconds(Clock::now() - start));
                std::fflush(stdout);
            }
        }
    }
}

// 6. Followers: what does it cost to have one, and to wait for it?
void followers(const fs::path& parent) {
    constexpr uint32_t kProducers = 4;
    struct Setup {
        const char* name;
        size_t followers;
        uint32_t wait_for;
    };
    constexpr Setup kSetups[] = {
        {"no follower", 0, 0}, {"not waiting", 1, 0}, {"waiting for 1", 1, 1}, {"waiting for 2", 2, 2}};
    std::puts("run,batch,fsync,setup,messages_per_s,p50_ms,p99_ms");
    for (int run = 1; run <= kRuns; ++run) {
        for (const size_t batch : {1, 10, 100, 1000}) {
            for (const FsyncMode fsync : {FsyncMode::kAlways, FsyncMode::kNever}) {
                for (const Setup& setup : kSetups) {
                    const Folder folder(parent);
                    BrokerOptions options = BrokerProcess::options_for(folder.path() / "leader", fsync);
                    options.wait_for_followers = setup.wait_for;
                    const BrokerProcess leader(options);
                    client::Client client(leader.client());
                    protocol::TopicConfig config;
                    config.partitions = kProducers;
                    client.create_topic("data", config);
                    std::vector<std::unique_ptr<BrokerProcess>> copies;
                    for (size_t i = 0; i < setup.followers; ++i) {
                        BrokerOptions follower = BrokerProcess::options_for(folder.path() / std::to_string(i), fsync);
                        follower.follow = LeaderAddress{"127.0.0.1", leader.client().port};
                        copies.push_back(std::make_unique<BrokerProcess>(follower));
                    }
                    for (const auto& copy : copies) wait_until_it_copies(*copy, kProducers);

                    std::mutex mutex;
                    std::vector<double> latencies;
                    const Clock::time_point start = Clock::now();
                    run_threads(kProducers, [&](size_t producer) {
                        client::Client own(leader.client());
                        std::vector<double> mine;
                        while (Clock::now() - start < kRunTime) {
                            const Clock::time_point sent = Clock::now();
                            own.produce("data", static_cast<uint32_t>(producer), messages(batch, 100));
                            mine.push_back(seconds(Clock::now() - sent) * 1000);
                        }
                        std::lock_guard lock(mutex);
                        latencies.insert(latencies.end(), mine.begin(), mine.end());
                    });
                    const double took = seconds(Clock::now() - start);
                    std::printf("%d,%zu,%s,%s,%.0f,%.3f,%.3f\n", run, batch,
                                std::string(fsync_mode_name(fsync)).c_str(), setup.name,
                                static_cast<double>(latencies.size() * batch) / took, percentile(latencies, 0.5),
                                percentile(latencies, 0.99));
                    std::fflush(stdout);
                }
            }
        }
    }
}

struct Experiment {
    const char* name;
    void (*run)(const fs::path&);
    const char* question;
};

constexpr Experiment kExperiments[] = {
    {"group-commit", group_commit, "writers sharing a flush, against one flush each"},
    {"zero-copy", zero_copy, "sendfile, against reading and sending"},
    {"batches", batches, "messages per request"},
    {"sparse-index", sparse_index, "distance between index entries"},
    {"recovery", recovery, "starting after a crash, with and without segments"},
    {"followers", followers, "having followers, and waiting for them"},
};

}  // namespace

int main(int argc, char** argv) {
    for (const Experiment& experiment : kExperiments) {
        if (argc < 2 || argc > 3 || std::string(argv[1]) != experiment.name) continue;
        try {
            experiment.run(argc == 3 ? argv[2] : ".");
            return 0;
        } catch (const std::exception& e) {
            std::cerr << "minikafka-experiments: " << e.what() << '\n';
            return 1;
        }
    }
    std::cerr << "Usage: minikafka-experiments EXPERIMENT [FOLDER]\n\n"
                 "Works in a temporary folder inside FOLDER (default: the current one) and prints CSV.\n"
                 "FOLDER should be on a real disk, or the flushes cost nothing.\n\n";
    for (const Experiment& experiment : kExperiments) {
        std::fprintf(stderr, "  %-14s %s\n", experiment.name, experiment.question);
    }
    return 2;
}
