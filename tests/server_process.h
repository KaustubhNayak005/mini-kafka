#pragma once

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/file.h"
#include "test_util.h"

namespace mk::test {

// Seed and number of kills can be changed to run longer or to repeat a failure:
//   MK_CRASH_SEED=7 MK_CRASH_ROUNDS=500 ./crash_test
inline unsigned setting(const char* name, unsigned fallback) {
    const char* text = std::getenv(name);
    return text == nullptr ? fallback : static_cast<unsigned>(std::stoul(text));
}

// The real minikafka-server in its own process.
class ServerProcess {
public:
    ServerProcess(const std::filesystem::path& data, const std::string& fsync,
                  const std::vector<std::string>& more = {}, uint16_t port = 0) {
        int ends[2];
        if (::pipe2(ends, O_CLOEXEC) != 0) throw_errno("pipe");
        const UniqueFd output(ends[0]);
        UniqueFd input(ends[1]);
        // Small segments, so that kills also land while a new one is started.
        std::vector<std::string> words{
            MK_SERVER_PATH,        "--data-dir", data.string(),     "--port", std::to_string(port), "--fsync", fsync,
            "--fsync-interval-ms", "20",         "--segment-bytes", "20000"};
        words.insert(words.end(), more.begin(), more.end());
        std::vector<char*> arguments;
        for (const std::string& word : words) arguments.push_back(const_cast<char*>(word.c_str()));
        arguments.push_back(nullptr);

        pid_ = ::fork();
        if (pid_ < 0) throw_errno("fork");
        if (pid_ == 0) {
            ::dup2(input.get(), STDOUT_FILENO);
            ::execv(MK_SERVER_PATH, arguments.data());
            ::_exit(127);
        }
        input.reset();

        // It prints "listening on 127.0.0.1:PORT" when it is ready.
        std::string line;
        for (char c = 0; ::read(output.get(), &c, 1) == 1 && c != '\n';) line += c;
        const size_t colon = line.rfind(':');
        if (!line.starts_with("listening on ") || colon == std::string::npos) {
            kill();
            throw std::runtime_error("server did not start: '" + line + "'");
        }
        port_ = static_cast<uint16_t>(std::stoul(line.substr(colon + 1)));
    }
    ~ServerProcess() { kill(); }
    ServerProcess(const ServerProcess&) = delete;
    ServerProcess& operator=(const ServerProcess&) = delete;

    void kill() { end(SIGKILL); }
    void freeze() { ::kill(pid_, SIGSTOP); }  // it stands still, but its connections stay open
    int stop() { return end(SIGTERM); }

    uint16_t port() const { return port_; }

    client::ClientOptions client_options() const {
        client::ClientOptions options;
        options.port = port_;
        options.request_timeout = std::chrono::seconds(20);
        return options;
    }

private:
    int end(int signal) {
        if (pid_ <= 0) return -1;
        ::kill(pid_, signal);
        int status = 0;
        ::waitpid(pid_, &status, 0);
        pid_ = -1;
        return status;
    }

    pid_t pid_ = -1;
    uint16_t port_ = 0;
};

// Everything in a partition that consumers can see.
inline std::vector<Record> read_partition(client::Client& client, const std::string& topic, uint32_t partition) {
    std::vector<Record> all;
    const uint64_t end = client.list_offsets(topic, partition).end_offset;
    while (all.size() < end) {
        protocol::FetchRequest request;
        request.topic = topic;
        request.max_bytes = 1 << 20;
        request.positions = {{partition, all.size()}};
        const auto part = decode_records(client.fetch(request).partitions.at(0).records);
        if (part.empty()) throw std::runtime_error("fetch made no progress");
        for (const Record& record : part) {
            if (record.offset != all.size()) throw std::runtime_error("offsets are not in sequence");
            all.push_back(record);
        }
    }
    return all;
}

}  // namespace mk::test
