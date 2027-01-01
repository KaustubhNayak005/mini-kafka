// minikafka-server: the broker as a program. Reads its settings from the
// command line, serves until SIGTERM or Ctrl-C, then shuts down cleanly.

#include <signal.h>
#include <sys/resource.h>

#include <algorithm>
#include <charconv>
#include <cstdio>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>

#include "broker/broker.h"
#include "network/server.h"

namespace {

constexpr const char* kVersion = "1.0.0";

constexpr const char* kUsage = R"(usage: minikafka-server --data-dir DIR [options]

  --data-dir DIR            where topics and group progress are kept (required)
  --host HOST               address to listen on (default 127.0.0.1)
  --port PORT               port to listen on, 0 picks a free one (default 9092)
  --workers N               threads that read and write files (default: one per CPU, 4 to 16)

  --fsync MODE              when a message counts as saved:
                              always    on the disk before the producer is answered (default)
                              interval  on the disk every --fsync-interval-ms
                              never     whenever Linux decides
  --fsync-interval-ms N     (default 200)

  --segment-bytes N         start a new log file at this size (default 67108864)
  --retention-bytes N       delete old files while a partition is larger, -1 = never (default -1)
  --retention-ms N          delete files older than this, -1 = never (default -1)
  --retention-check-ms N    how often to look for old files (default 30000)
  --max-message-bytes N     largest key + value + headers (default 1048576)

  --follow HOST:PORT        only keep a copy of everything that broker has
  --wait-for-followers N    a message counts as saved once N followers have it too (default 0)
  --follower-timeout-ms N   how long a producer waits for them (default 10000)

  --help, --version
)";

struct UsageError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

int64_t parse_number(const std::string& flag, std::string_view text, int64_t low, int64_t high) {
    int64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc() || end != text.data() + text.size() || value < low || value > high) {
        throw UsageError(flag + " needs a number from " + std::to_string(low) + " to " + std::to_string(high) +
                         ", not '" + std::string(text) + "'");
    }
    return value;
}

// "host:port", or "[::1]:port" for an IPv6 address.
mk::LeaderAddress parse_address(const std::string& flag, const std::string& text) {
    const size_t colon = text.rfind(':');
    if (colon == std::string::npos || colon == 0) throw UsageError(flag + " needs HOST:PORT, not '" + text + "'");
    std::string host = text.substr(0, colon);
    if (host.size() > 2 && host.front() == '[' && host.back() == ']') host = host.substr(1, host.size() - 2);
    return {host, static_cast<uint16_t>(parse_number(flag, std::string_view(text).substr(colon + 1), 1, 65535))};
}

struct Settings {
    mk::BrokerOptions broker;
    mk::net::ServerOptions network;
};

// Nothing if the program only had to print something.
std::optional<Settings> parse(int argc, char** argv) {
    Settings s;
    s.network.workers = std::clamp<size_t>(std::thread::hardware_concurrency(), 4, 16);

    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    constexpr int64_t kDay = 24 * 3600 * 1000;
    using Setter = std::function<void(const std::string& flag, const std::string& value)>;
    const auto number = [](int64_t low, int64_t high, std::function<void(int64_t)> set) -> Setter {
        return [=](const std::string& flag, const std::string& value) { set(parse_number(flag, value, low, high)); };
    };
    const std::map<std::string, Setter> flags{
        {"--data-dir", [&](auto&, auto& v) { s.broker.data_dir = v; }},
        {"--host", [&](auto&, auto& v) { s.network.host = v; }},
        {"--port", number(0, 65535, [&](int64_t v) { s.network.port = static_cast<uint16_t>(v); })},
        {"--workers", number(1, 256, [&](int64_t v) { s.network.workers = static_cast<size_t>(v); })},
        {"--fsync",
         [&](auto&, auto& v) {
             const auto mode = mk::parse_fsync_mode(v);
             if (!mode) throw UsageError("--fsync needs always, interval or never, not '" + v + "'");
             s.broker.log.fsync = *mode;
         }},
        {"--fsync-interval-ms",
         number(1, kDay, [&](int64_t v) { s.broker.fsync_interval = std::chrono::milliseconds(v); })},
        {"--segment-bytes",
         number(1, int64_t{1} << 31, [&](int64_t v) { s.broker.log.segment_bytes = static_cast<uint64_t>(v); })},
        {"--retention-bytes", number(-1, kMax, [&](int64_t v) { s.broker.log.retention_bytes = v; })},
        {"--retention-ms", number(-1, kMax, [&](int64_t v) { s.broker.log.retention_ms = v; })},
        {"--retention-check-ms",
         number(1, kDay, [&](int64_t v) { s.broker.retention_interval = std::chrono::milliseconds(v); })},
        {"--max-message-bytes",
         number(1, 32 * 1024 * 1024, [&](int64_t v) { s.broker.max_message_bytes = static_cast<uint32_t>(v); })},
        {"--follow", [&](auto& flag, auto& v) { s.broker.follow = parse_address(flag, v); }},
        {"--wait-for-followers",
         number(0, 100, [&](int64_t v) { s.broker.wait_for_followers = static_cast<uint32_t>(v); })},
        {"--follower-timeout-ms",
         number(1, kDay, [&](int64_t v) { s.broker.follower_timeout = std::chrono::milliseconds(v); })},
    };

    for (int i = 1; i < argc; ++i) {
        std::string flag = argv[i];
        if (flag == "--help" || flag == "-h") {
            std::fputs(kUsage, stdout);
            return std::nullopt;
        }
        if (flag == "--version") {
            std::printf("minikafka-server %s\n", kVersion);
            return std::nullopt;
        }
        std::optional<std::string> value;
        if (const size_t equals = flag.find('='); equals != std::string::npos) {
            value = flag.substr(equals + 1);
            flag.resize(equals);
        }
        const auto it = flags.find(flag);
        if (it == flags.end()) throw UsageError("unknown option '" + flag + "'");
        if (!value) {
            if (++i == argc) throw UsageError(flag + " needs a value");
            value = argv[i];
        }
        it->second(flag, *value);
    }
    if (s.broker.data_dir.empty()) throw UsageError("--data-dir is required");
    if (s.broker.follow && s.broker.wait_for_followers > 0) {
        throw UsageError("--wait-for-followers is for the leader, --follow for a follower");
    }
    // Leave room for the rest of the request around the largest message.
    s.network.max_frame_bytes = std::max(s.network.max_frame_bytes, s.broker.max_message_bytes + 1024 * 1024);
    return s;
}

// Every partition keeps files open and every client needs a socket. The usual
// limit of 1024 is only a default, which a program may raise for itself.
void allow_many_open_files() {
    rlimit limit{};
    if (::getrlimit(RLIMIT_NOFILE, &limit) != 0) return;
    limit.rlim_cur = limit.rlim_max;
    ::setrlimit(RLIMIT_NOFILE, &limit);
}

mk::net::Server* running_server = nullptr;

void serve(const Settings& settings) {
    allow_many_open_files();
    mk::Broker broker(settings.broker);
    mk::net::Server server(settings.network, broker);
    broker.set_wake([&server] { server.wake(); });

    running_server = &server;
    struct sigaction action{};
    action.sa_handler = [](int) { running_server->stop(); };
    ::sigaction(SIGTERM, &action, nullptr);
    ::sigaction(SIGINT, &action, nullptr);

    std::printf("listening on %s:%u\n", settings.network.host.c_str(), static_cast<unsigned>(server.port()));
    std::fflush(stdout);
    server.run();

    // A second signal while the last data is being flushed must not touch the
    // server any more.
    action.sa_handler = SIG_IGN;
    ::sigaction(SIGTERM, &action, nullptr);
    ::sigaction(SIGINT, &action, nullptr);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (const auto settings = parse(argc, argv)) serve(*settings);
        return 0;
    } catch (const UsageError& e) {
        std::fprintf(stderr, "minikafka-server: %s\nTry 'minikafka-server --help'.\n", e.what());
        return 2;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "minikafka-server: %s\n", e.what());
        return 1;
    }
}
