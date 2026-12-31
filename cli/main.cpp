// minikafka: talk to a broker from the command line.

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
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
#include "client/consumer.h"
#include "client/producer.h"
#include "common/file.h"
#include "storage/segment.h"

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

  consume TOPIC                 Print messages; Ctrl-C stops
      --group GROUP             Read as part of a group, which remembers its place
      --member I/N              Be consumer I of N in the group (from 0, default 0/1)
      --from-beginning          Without a group: start at the oldest message
                                instead of waiting for new ones
      --max-messages N          Stop after N messages
      --exit-when-idle MS       Stop when nothing has come for this long
      --fail-if-contains TEXT   Pretend that messages containing TEXT cannot be
                                processed, to try out retries (needs --group)
      --details                 Also show partition, offset, time, key and headers

  group describe GROUP TOPIC    How far a group has got, and how far it is behind
  group seek GROUP TOPIC PARTITION OFFSET
                                Make a group continue at OFFSET (stop its
                                consumers first)

  inspect FILE.log              Check a segment file and print its messages,
                                without a broker

HOST defaults to 127.0.0.1 and PORT to 9092.
Exit status: 0 = fine, 1 = something failed, 2 = the command was wrong.
)";

// The command itself is wrong, as opposed to going wrong.
class UsageError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

std::atomic<bool> g_stop{false};
static_assert(std::atomic<bool>::is_always_lock_free, "needed to set it from a signal handler");

void stop_on_signals() {
    struct sigaction action{};
    action.sa_handler = [](int) { g_stop = true; };
    ::sigaction(SIGINT, &action, nullptr);
    ::sigaction(SIGTERM, &action, nullptr);
}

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
            "--group", "--member", "--max-messages", "--exit-when-idle", "--fail-if-contains",
        };
        static const std::set<std::string, std::less<>> switches{"--from-beginning", "--details", "--help"};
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

// Shows control characters as \xNN, so that a message cannot garble the terminal.
std::string printable(std::string_view text) {
    std::string out;
    for (const char c : text) {
        const auto byte = static_cast<unsigned char>(c);
        if (byte >= 0x20 && byte != 0x7F) {
            out += c;
        } else {
            std::array<char, 8> code{};
            std::snprintf(code.data(), code.size(), "\\x%02X", byte);
            out += code.data();
        }
    }
    return out;
}

std::string time_text(int64_t timestamp_ms) {
    const auto seconds = static_cast<time_t>(timestamp_ms / 1000);
    tm utc{};
    if (timestamp_ms < 0 || ::gmtime_r(&seconds, &utc) == nullptr) return std::to_string(timestamp_ms) + "ms";
    std::array<char, 40> date{};
    const size_t size = ::strftime(date.data(), date.size(), "%Y-%m-%dT%H:%M:%S", &utc);
    std::array<char, 8> fraction{};
    std::snprintf(fraction.data(), fraction.size(), ".%03dZ", static_cast<int>(timestamp_ms % 1000));
    return std::string(date.data(), size) + fraction.data();
}

std::string details(const Record& record) {
    std::string out = "offset=" + std::to_string(record.offset) + " time=" + time_text(record.timestamp_ms);
    if (!record.key.empty()) out += " key=" + printable(record.key);
    for (const Header& header : record.headers) out += " " + printable(header.name) + "=" + printable(header.value);
    return out + " | " + printable(record.value);
}

void print(uint32_t partition, const Record& record, bool with_details) {
    if (with_details) {
        std::cout << "partition=" << partition << " " << details(record) << '\n';
    } else {
        std::cout << record.value << '\n';
    }
}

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

// When consume should stop, however it reads.
class StopRule {
public:
    explicit StopRule(const Arguments& arguments)
        : limit_(arguments.number<uint64_t>("--max-messages", 1)),
          idle_(arguments.number<uint32_t>("--exit-when-idle", 1)) {}

    void count_message() {
        ++printed_;
        active();
    }
    // `ahead`: something is due to happen, such as a retry.
    void active(milliseconds ahead = {}) { last_active_ = std::max(last_active_, Clock::now() + ahead); }

    bool stop() const {
        return g_stop || (limit_ && printed_ >= *limit_) ||
               (idle_ && Clock::now() - last_active_ >= milliseconds(*idle_));
    }
    milliseconds wait() const { return milliseconds(idle_ ? std::min<uint32_t>(*idle_, 250) : 250); }

private:
    std::optional<uint64_t> limit_;
    std::optional<uint32_t> idle_;
    uint64_t printed_ = 0;
    Clock::time_point last_active_ = Clock::now();
};

int consume_group(client::ConsumerOptions options, const Arguments& arguments) {
    if (arguments.has("--from-beginning")) {
        throw UsageError("--from-beginning is for reading without a group; use 'group seek' to move a group");
    }
    if (const auto member = arguments.text("--member")) {
        const size_t slash = member->find('/');
        if (slash == std::string::npos) throw UsageError("--member must look like 0/2, not '" + *member + "'");
        const std::string_view text = *member;
        options.member_count = parse_number<uint32_t>(text.substr(slash + 1), "the member count", 1);
        options.member_index =
            parse_number<uint32_t>(text.substr(0, slash), "the member number", 0, options.member_count - 1);
    }
    const std::optional<std::string> bad_text = arguments.text("--fail-if-contains");
    const bool with_details = arguments.has("--details");
    StopRule rule(arguments);
    options.max_wait = rule.wait();
    client::Consumer consumer(options);

    while (!rule.stop()) {
        const std::vector<client::Message> messages = consumer.poll();
        std::map<uint32_t, const client::Message*> done;  // the last one per partition
        std::set<uint32_t> set_aside;                     // partitions with a failure: the rest comes again
        for (const client::Message& message : messages) {
            if (rule.stop()) break;
            if (set_aside.contains(message.partition)) continue;
            if (bad_text && message.record.value.find(*bad_text) != std::string::npos) {
                flush_output();
                const auto result = consumer.nack(message, "contains '" + *bad_text + "'");
                done.erase(message.partition);
                set_aside.insert(message.partition);
                std::cerr << "failed: partition " << message.partition << " offset " << message.record.offset
                          << ", attempt " << result.attempts;
                if (result.dead_lettered) {
                    std::cerr << ", moved to " << result.dead_letter_topic << '\n';
                } else {
                    std::cerr << ", trying again in " << result.retry_after_ms << " ms\n";
                }
                rule.active(milliseconds(result.retry_after_ms));
                continue;
            }
            print(message.partition, message.record, with_details);
            done[message.partition] = &message;
            rule.count_message();
        }
        flush_output();
        for (const auto& [partition, message] : done) consumer.commit(*message);
    }
    return 0;
}

int consume_all(const client::ClientOptions& options, const std::string& topic, const Arguments& arguments) {
    for (const char* option : {"--member", "--fail-if-contains"}) {
        if (arguments.has(option)) throw UsageError(std::string(option) + " needs --group");
    }
    const bool with_details = arguments.has("--details");
    StopRule rule(arguments);
    client::Client broker(options);

    protocol::FetchRequest request;
    request.topic = topic;
    request.max_bytes = 1024 * 1024;
    request.max_wait_ms = static_cast<uint32_t>(rule.wait().count());
    const uint32_t partitions = broker.describe_topic(topic).config.partitions;
    for (uint32_t p = 0; p < partitions; ++p) {
        const protocol::ListOffsetsResponse offsets = broker.list_offsets(topic, p);
        request.positions.push_back({p, arguments.has("--from-beginning") ? offsets.start_offset : offsets.end_offset});
    }

    while (!rule.stop()) {
        for (const protocol::FetchedPartition& fetched : broker.fetch(request).partitions) {
            const auto position =
                std::find_if(request.positions.begin(), request.positions.end(),
                             [&](const auto& candidate) { return candidate.partition == fetched.partition; });
            if (position == request.positions.end()) continue;
            if (fetched.error == ErrorCode::kOffsetOutOfRange) {
                std::cerr << "partition " << fetched.partition << ": skipping from offset " << position->offset
                          << " to " << fetched.start_offset << ", deleted meanwhile\n";
                position->offset = fetched.start_offset;
                continue;
            }
            if (fetched.error != ErrorCode::kNone) {
                throw Error(fetched.error, "partition " + std::to_string(fetched.partition) + ": " +
                                               std::string(error_name(fetched.error)));
            }
            for (const Record& record : decode_records(fetched.records)) {
                if (rule.stop()) break;
                print(fetched.partition, record, with_details);
                position->offset = record.offset + 1;
                rule.count_message();
            }
        }
        flush_output();
        // Ask for a different partition first each time, so that a busy one
        // cannot crowd out the others.
        std::rotate(request.positions.begin(), request.positions.begin() + 1, request.positions.end());
    }
    return 0;
}

int consume(const client::ClientOptions& options, const std::string& topic, const Arguments& arguments) {
    stop_on_signals();
    const std::optional<std::string> group = arguments.text("--group");
    if (!group) return consume_all(options, topic, arguments);
    client::ConsumerOptions consumer_options;
    consumer_options.client = options;
    consumer_options.group = *group;
    consumer_options.topic = topic;
    return consume_group(std::move(consumer_options), arguments);
}

int group_describe(client::Client& broker, const std::string& group, const std::string& topic) {
    std::vector<std::vector<std::string>> rows{{"PARTITION", "COMMITTED", "END", "LAG", "ATTEMPTS", "CONSUMER"}};
    for (const auto& p : broker.describe_group(group, topic).partitions) {
        rows.push_back({std::to_string(p.partition), p.committed ? std::to_string(*p.committed) : "-",
                        std::to_string(p.end_offset), std::to_string(p.lag()), std::to_string(p.attempts),
                        p.owned ? "connected" : "-"});
    }
    print_table(rows);
    return 0;
}

int group_seek(client::Client& broker, const std::string& group, const std::string& topic, uint32_t partition,
               uint64_t offset) {
    const uint32_t partitions = broker.describe_topic(topic).config.partitions;
    if (partition >= partitions) {
        throw Error(ErrorCode::kInvalidArgument, topic + " has only " + std::to_string(partitions) +
                                                     (partitions == 1 ? " partition" : " partitions"));
    }
    // With as many members as partitions, member p owns exactly partition p.
    protocol::JoinGroupRequest join;
    join.group = group;
    join.topic = topic;
    join.member_index = partition;
    join.member_count = partitions;
    broker.join_group(join);

    protocol::CommitRequest commit;
    commit.group = group;
    commit.topic = topic;
    commit.partition = partition;
    commit.offset = offset;
    broker.commit(commit);
    std::cout << "group " << group << " continues at offset " << offset << " of " << topic << " partition " << partition
              << '\n';
    return 0;
}

int inspect(const std::string& path) {
    const UniqueFd file = open_file(path, O_RDONLY);
    const uint64_t size = file_size(file.get());
    RecordScanner scanner(file.get(), 0, size);
    uint64_t count = 0;
    std::optional<uint64_t> expected;
    while (scanner.next()) {
        if (expected && scanner.offset() != *expected) {
            flush_output();
            std::cerr << "out of sequence at byte " << scanner.position() << ": offset " << scanner.offset()
                      << " follows " << *expected - 1 << '\n';
            return 1;
        }
        std::cout << "byte=" << scanner.position() << " " << details(decode_record(scanner.bytes())) << '\n';
        expected = scanner.offset() + 1;
        ++count;
    }
    std::cout << count << (count == 1 ? " good message, " : " good messages, ") << size << " bytes\n";
    flush_output();
    if (scanner.status() == RecordStatus::kOk) return 0;
    std::cerr << (scanner.status() == RecordStatus::kIncomplete ? "cut off" : "damaged") << " at byte "
              << scanner.position() << "; " << size - scanner.position() << " bytes from there on are not readable\n";
    return 1;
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
    if (is({"consume"}, 1,
           {"--group", "--member", "--from-beginning", "--max-messages", "--exit-when-idle", "--fail-if-contains",
            "--details"})) {
        return consume(options, words[1], arguments);
    }
    if (is({"group", "describe"}, 2)) return group_describe(broker, words[2], words[3]);
    if (is({"group", "seek"}, 4)) {
        return group_seek(broker, words[2], words[3], parse_number<uint32_t>(words[4], "PARTITION"),
                          parse_number<uint64_t>(words[5], "OFFSET"));
    }
    if (is({"inspect"}, 1)) return inspect(words[1]);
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
