// minikafka: talk to a broker from the command line.

#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "client/client.h"
#include "client/producer.h"
#include "common/file.h"

namespace {

using namespace mk;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr const char* kHelp = R"(minikafka - command-line client for the mini-kafka broker

Usage: minikafka [--host HOST] [--port PORT] COMMAND

  ping                          Check that the broker answers

  topic create NAME             Create a topic
      --partitions N            Number of partitions (default 1)
      --max-attempts N          Failures before a message is dead-lettered,
                                0 = retry for ever (default 5)
      --retry-backoff-ms N      Pause after the first failure; it doubles after
                                each further one (default 1000)
  topic list                    List all topics
  topic describe NAME           Settings and offsets of one topic

  produce TOPIC                 Send every line of standard input as a message
      --key-separator TEXT      The part of a line before TEXT is the key

HOST defaults to 127.0.0.1 and PORT to 9092.
Exit status: 0 = fine, 1 = something failed, 2 = the command was wrong.
)";

// The command itself is wrong, as opposed to going wrong.
class UsageError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

template <typename T>
T parse_number(std::string_view text, const std::string& what, T min = 0, T max = std::numeric_limits<T>::max()) {
    T value{};
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc() || end != text.data() + text.size() || value < min || value > max) {
        throw UsageError(what + " must be a whole number from " + std::to_string(min) + " to " + std::to_string(max) +
                         ", not '" + std::string(text) + "'");
    }
    return value;
}

// Sorts the command line into plain words and options, in any order.
class Arguments {
public:
    Arguments(int argc, char** argv) {
        static const std::set<std::string, std::less<>> with_value{
            "--host",  "--port",   "--partitions",   "--max-attempts",   "--retry-backoff-ms", "--key-separator",
        };
        static const std::set<std::string, std::less<>> switches{"--help"};
        for (int i = 1; i < argc; ++i) {
            const std::string argument = argv[i];
            if (!argument.starts_with("--")) {
                if (argument == "-h") {
                    options_["--help"];
                } else {
                    words_.push_back(argument);
                }
            } else if (switches.contains(argument)) {
                options_[argument];
            } else if (with_value.contains(argument)) {
                if (++i == argc) throw UsageError(argument + " needs a value");
                if (!options_.emplace(argument, argv[i]).second) throw UsageError(argument + " is given twice");
            } else {
                throw UsageError("unknown option " + argument);
            }
        }
    }

    const std::vector<std::string>& words() const { return words_; }
    bool has(const std::string& option) const { return options_.contains(option); }

    std::optional<std::string> text(const std::string& option) const {
        const auto it = options_.find(option);
        return it == options_.end() ? std::nullopt : std::optional(it->second);
    }

    template <typename T>
    std::optional<T> number(const std::string& option, T min = 0) const {
        const auto value = text(option);
        return value ? std::optional(parse_number<T>(*value, option, min)) : std::nullopt;
    }

    // An option that has no effect is more likely a mistake than a wish.
    void allow_only(const std::string& command, std::set<std::string> options) const {
        options.insert({"--host", "--port"});
        for (const auto& [name, value] : options_) {
            if (!options.contains(name)) throw UsageError(name + " does not belong to '" + command + "'");
        }
    }

private:
    std::vector<std::string> words_;
    std::map<std::string, std::string> options_;
};

// Call before telling the broker that messages are done: a message that never
// reached the screen or the file must not count as consumed.
void flush_output() {
    if (!std::cout.flush()) throw std::runtime_error("cannot write the output");
}

// Text in columns that are just wide enough.
void print_table(const std::vector<std::vector<std::string>>& rows) {
    std::vector<size_t> widths;
    for (const auto& row : rows) {
        widths.resize(std::max(widths.size(), row.size()));
        for (size_t i = 0; i < row.size(); ++i) widths[i] = std::max(widths[i], row[i].size());
    }
    for (const auto& row : rows) {
        std::string line;
        for (size_t i = 0; i < row.size(); ++i) {
            line += row[i];
            if (i + 1 < row.size()) line.append(widths[i] + 2 - row[i].size(), ' ');
        }
        std::cout << line << '\n';
    }
}

// Reads standard input line by line and can tell whether more is ready now.
class LineReader {
public:
    bool next(std::string& line) {
        while (true) {
            const size_t end = buffer_.find('\n', start_);
            if (end != std::string::npos) {
                line.assign(buffer_, start_, end - start_);
                start_ = end + 1;
                return true;
            }
            buffer_.erase(0, start_);
            start_ = 0;
            if (finished_) {
                line = std::move(buffer_);  // the last line may lack its newline
                buffer_.clear();
                return !line.empty();
            }
            fill();
        }
    }

    bool more_is_ready() const {
        if (buffer_.find('\n', start_) != std::string::npos) return true;
        pollfd p{STDIN_FILENO, POLLIN, 0};
        return ::poll(&p, 1, 0) != 0;
    }

private:
    void fill() {
        const size_t have = buffer_.size();
        buffer_.resize(have + 64 * 1024);
        ssize_t got = 0;
        do {
            got = ::read(STDIN_FILENO, buffer_.data() + have, buffer_.size() - have);
        } while (got < 0 && errno == EINTR);
        if (got < 0) throw_errno("read standard input");
        buffer_.resize(have + static_cast<size_t>(got));
        finished_ = got == 0;
    }

    std::string buffer_;
    size_t start_ = 0;
    bool finished_ = false;
};

int ping(client::Client& broker) {
    const auto start = Clock::now();
    broker.ping();
    const std::chrono::duration<double, std::milli> took = Clock::now() - start;
    std::cout << "the broker answered in " << std::fixed << std::setprecision(2) << took.count() << " ms\n";
    return 0;
}

int topic_create(client::Client& broker, const std::string& name, const Arguments& arguments) {
    protocol::TopicConfig config;
    config.partitions = arguments.number<uint32_t>("--partitions", 1).value_or(config.partitions);
    config.max_attempts = arguments.number<uint32_t>("--max-attempts").value_or(config.max_attempts);
    config.retry_backoff_ms = arguments.number<uint32_t>("--retry-backoff-ms").value_or(config.retry_backoff_ms);
    broker.create_topic(name, config);
    std::cout << "created topic " << name << " with " << config.partitions
              << (config.partitions == 1 ? " partition\n" : " partitions\n");
    return 0;
}

int topic_list(client::Client& broker) {
    std::vector<std::vector<std::string>> rows{{"TOPIC", "PARTITIONS", "MAX-ATTEMPTS", "RETRY-BACKOFF-MS"}};
    for (const protocol::TopicInfo& topic : broker.list_topics()) {
        rows.push_back({topic.name, std::to_string(topic.config.partitions), std::to_string(topic.config.max_attempts),
                        std::to_string(topic.config.retry_backoff_ms)});
    }
    print_table(rows);
    return 0;
}

int topic_describe(client::Client& broker, const std::string& name) {
    const protocol::TopicInfo topic = broker.describe_topic(name);
    std::cout << "topic " << topic.name << ": max attempts " << topic.config.max_attempts << ", retry backoff "
              << topic.config.retry_backoff_ms << " ms\n";
    std::vector<std::vector<std::string>> rows{{"PARTITION", "START", "END", "MESSAGES"}};
    for (uint32_t p = 0; p < topic.config.partitions; ++p) {
        const protocol::ListOffsetsResponse offsets = broker.list_offsets(name, p);
        rows.push_back({std::to_string(p), std::to_string(offsets.start_offset), std::to_string(offsets.end_offset),
                        std::to_string(offsets.end_offset - offsets.start_offset)});
    }
    print_table(rows);
    return 0;
}

int produce(const client::ClientOptions& options, const std::string& topic, const Arguments& arguments) {
    const std::optional<std::string> separator = arguments.text("--key-separator");
    if (separator && separator->empty()) throw UsageError("--key-separator must not be empty");

    client::ProducerOptions producer_options;
    producer_options.client = options;
    client::Producer producer(topic, producer_options);
    LineReader input;
    std::string line;
    uint64_t line_number = 0;
    std::string problem;
    try {
        while (input.next(line)) {
            ++line_number;
            std::string key;
            if (separator) {
                const size_t at = line.find(*separator);
                if (at == std::string::npos) {
                    problem = "line " + std::to_string(line_number) + " has no '" + *separator + "'";
                    break;
                }
                key = line.substr(0, at);
                line.erase(0, at + separator->size());
            }
            producer.send(line, key);
            // Typed by hand or trickling in: do not wait for a full batch.
            if (!input.more_is_ready()) producer.flush();
        }
        producer.flush();
    } catch (...) {
        std::cerr << "saved " << producer.confirmed() << " messages before the problem\n";
        throw;
    }
    std::cerr << "saved " << producer.confirmed() << (producer.confirmed() == 1 ? " message\n" : " messages\n");
    if (!problem.empty()) throw std::runtime_error(problem + "; stopped there");
    return 0;
}

int run(int argc, char** argv) {
    const Arguments arguments(argc, argv);
    if (arguments.has("--help")) {
        std::cout << kHelp;
        return 0;
    }

    const std::vector<std::string>& words = arguments.words();
    if (words.empty()) throw UsageError("no command given");

    client::ClientOptions options;
    options.host = arguments.text("--host").value_or(options.host);
    options.port = arguments.number<uint16_t>("--port", 1).value_or(options.port);
    client::Client broker(options);

    // Matches a command by its first words and checks what follows.
    const auto is = [&](std::vector<std::string> command, size_t parameters, std::set<std::string> allowed = {}) {
        if (words.size() < command.size() || !std::equal(command.begin(), command.end(), words.begin())) return false;
        std::string name = command.front();
        for (size_t i = 1; i < command.size(); ++i) name += " " + command[i];
        if (words.size() != command.size() + parameters) {
            throw UsageError("'" + name + "' takes " + std::to_string(parameters) +
                             (parameters == 1 ? " argument, not " : " arguments, not ") +
                             std::to_string(words.size() - command.size()));
        }
        arguments.allow_only(name, std::move(allowed));
        return true;
    };

    if (is({"ping"}, 0)) return ping(broker);
    if (is({"topic", "create"}, 1, {"--partitions", "--max-attempts", "--retry-backoff-ms"})) {
        return topic_create(broker, words[2], arguments);
    }
    if (is({"topic", "list"}, 0)) return topic_list(broker);
    if (is({"topic", "describe"}, 1)) return topic_describe(broker, words[2]);
    if (is({"produce"}, 1, {"--key-separator"})) return produce(options, words[1], arguments);
    throw UsageError("unknown command '" + words.front() + (words.size() > 1 ? " " + words[1] : "") + "'");
}

}  // namespace

int main(int argc, char** argv) {
    std::ios::sync_with_stdio(false);
    try {
        const int status = run(argc, argv);
        flush_output();
        return status;
    } catch (const UsageError& e) {
        std::cerr << "minikafka: " << e.what() << "\nTry 'minikafka --help'.\n";
        return 2;
    } catch (const std::exception& e) {
        std::cout.flush();
        std::cerr << "minikafka: " << e.what() << '\n';
        return 1;
    }
}
