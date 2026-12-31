// minikafka-bench: measures a running broker.
//
// Three runs, one after the other, on topics of their own:
//   1. producers save batches as fast as the broker confirms them
//   2. a consumer group reads everything back, and we count that nothing is
//      missing or repeated
//   3. single messages at a fixed, modest rate, timed from producer to consumer

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "client/client.h"
#include "client/consumer.h"
#include "common/bytes.h"

namespace {

using namespace mk;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr const char* kHelp = R"(minikafka-bench - measure a running mini-kafka broker

Usage: minikafka-bench [options]
  --host HOST       (default 127.0.0.1)
  --port PORT       (default 9092)
  --messages N      messages for the throughput runs (default 1000000)
  --size BYTES      size of each message (default 100)
  --batch N         messages per produce request (default 500)
  --producers N     producer threads, one connection each (default 4)
  --consumers N     consumer threads, one connection each (default 4)
  --partitions N    partitions of the topic (default 4)
  --rate N          messages per second for the latency run (default 200)

It creates two topics with new names and leaves them there, so point it at a
broker with a throwaway data folder.
)";

struct Settings {
    client::ClientOptions broker;
    uint64_t messages = 1'000'000;
    uint32_t size = 100;
    uint32_t batch = 500;
    uint32_t producers = 4;
    uint32_t consumers = 4;
    uint32_t partitions = 4;
    uint32_t rate = 200;
};

class UsageError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

template <typename T>
void set_number(T& target, const std::string& name, std::string_view text, T min, T max) {
    T value{};
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc() || end != text.data() + text.size() || value < min || value > max) {
        throw UsageError(name + " must be a whole number from " + std::to_string(min) + " to " + std::to_string(max));
    }
    target = value;
}

Settings parse(int argc, char** argv) {
    Settings s;
    for (int i = 1; i < argc; ++i) {
        const std::string name = argv[i];
        if (name == "--help" || name == "-h") {
            std::cout << kHelp;
            std::exit(0);
        }
        if (i + 1 == argc) throw UsageError(name + " needs a value");
        const std::string value = argv[++i];
        if (name == "--host") {
            s.broker.host = value;
        } else if (name == "--port") {
            set_number<uint16_t>(s.broker.port, name, value, 1, 65535);
        } else if (name == "--messages") {
            set_number<uint64_t>(s.messages, name, value, 1, 10'000'000'000);
        } else if (name == "--size") {
            set_number<uint32_t>(s.size, name, value, 1, 32 * 1024 * 1024);
        } else if (name == "--batch") {
            set_number<uint32_t>(s.batch, name, value, 1, 100'000);
        } else if (name == "--producers") {
            set_number<uint32_t>(s.producers, name, value, 1, 1000);
        } else if (name == "--consumers") {
            set_number<uint32_t>(s.consumers, name, value, 1, 1000);
        } else if (name == "--partitions") {
            set_number<uint32_t>(s.partitions, name, value, 1, 1024);
        } else if (name == "--rate") {
            set_number<uint32_t>(s.rate, name, value, 1, 100'000);
        } else {
            throw UsageError("unknown option " + name);
        }
    }
    return s;
}

// Starts the threads, waits for all of them and passes on the first failure.
void run_threads(uint32_t count, const std::function<void(uint32_t)>& work) {
    std::mutex mutex;
    std::exception_ptr failure;
    std::vector<std::thread> threads;
    for (uint32_t i = 0; i < count; ++i) {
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

double seconds_since(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

double ms(Clock::duration time) {
    return std::chrono::duration<double, std::milli>(time).count();
}

// The value that `share` of the samples do not exceed. `sorted` is not empty.
double percentile(const std::vector<double>& sorted, double share) {
    const auto rank = static_cast<size_t>(std::ceil(share * static_cast<double>(sorted.size())));
    return sorted[std::clamp<size_t>(rank, 1, sorted.size()) - 1];
}

void print_latency(const std::string& what, std::vector<double> samples) {
    std::sort(samples.begin(), samples.end());
    std::printf("  %-22s p50 %.2f ms   p99 %.2f ms", what.c_str(), percentile(samples, 0.5), percentile(samples, 0.99));
    // With fewer samples p99.9 is just the slowest one under another name.
    if (samples.size() >= 1000) std::printf("   p99.9 %.2f ms", percentile(samples, 0.999));
    std::printf("   max %.2f ms   (%zu samples)\n", samples.back(), samples.size());
}

void print_throughput(const std::string& what, uint64_t messages, uint32_t size, double seconds) {
    const double rate = static_cast<double>(messages) / seconds;
    std::printf("  %-22s %.0f messages/s   %.1f MB/s   (%llu messages in %.2f s)\n", what.c_str(), rate,
                rate * size / 1e6, static_cast<unsigned long long>(messages), seconds);
}

void produce_run(const Settings& s, const std::string& topic) {
    // The broker does not compress, so equal messages are no easier for it.
    const std::string payload(s.size, 'x');
    std::atomic<uint64_t> next_batch{0};
    const uint64_t batches = (s.messages + s.batch - 1) / s.batch;
    std::mutex mutex;
    std::vector<double> latencies;

    const Clock::time_point start = Clock::now();
    run_threads(s.producers, [&](uint32_t) {
        client::Client broker(s.broker);
        std::vector<double> mine;
        for (uint64_t b = next_batch++; b < batches; b = next_batch++) {
            const uint64_t size = std::min<uint64_t>(s.batch, s.messages - b * s.batch);
            Record record;
            record.value = payload;
            std::vector<Record> records(size, record);
            const Clock::time_point sent = Clock::now();
            broker.produce(topic, static_cast<uint32_t>(b % s.partitions), std::move(records));
            mine.push_back(ms(Clock::now() - sent));
        }
        std::lock_guard lock(mutex);
        latencies.insert(latencies.end(), mine.begin(), mine.end());
    });
    print_throughput("produce", s.messages, s.size, seconds_since(start));
    print_latency("produce one batch", std::move(latencies));
}

bool consume_run(const Settings& s, const std::string& topic) {
    std::atomic<uint64_t> received{0};
    std::atomic<uint64_t> wrong{0};
    std::atomic<int64_t> last_progress{Clock::now().time_since_epoch().count()};
    const auto stalled = [&] {
        return Clock::now() - Clock::time_point(Clock::duration(last_progress.load())) > std::chrono::seconds(10);
    };

    const Clock::time_point start = Clock::now();
    std::atomic<double> finished{0};
    run_threads(s.consumers, [&](uint32_t index) {
        client::ConsumerOptions options;
        options.client = s.broker;
        options.group = "bench";
        options.topic = topic;
        options.member_index = index;
        options.member_count = s.consumers;
        options.max_wait = milliseconds(100);
        client::Consumer consumer(options);
        std::map<uint32_t, uint64_t> expected;  // the next offset per partition

        while (received < s.messages && !stalled()) {
            const std::vector<client::Message> messages = consumer.poll();
            if (messages.empty()) continue;
            for (size_t i = 0; i < messages.size(); ++i) {
                const client::Message& m = messages[i];
                // In order, without a gap or a repeat, and the right size.
                if (m.record.offset != expected[m.partition]++ || m.record.value.size() != s.size) ++wrong;
                if (i + 1 == messages.size() || messages[i + 1].partition != m.partition) consumer.commit(m);
            }
            last_progress = Clock::now().time_since_epoch().count();
            if ((received += messages.size()) >= s.messages) finished = seconds_since(start);
        }
    });
    const uint64_t count = received;
    if (count == s.messages && wrong == 0) {
        print_throughput("consume", count, s.size, finished);
        std::printf("  check                  all %llu messages came back exactly once, in order\n",
                    static_cast<unsigned long long>(count));
        return true;
    }
    std::printf("  check                  FAILED: sent %llu, received %llu, %llu out of sequence or damaged\n",
                static_cast<unsigned long long>(s.messages), static_cast<unsigned long long>(count),
                static_cast<unsigned long long>(wrong.load()));
    return false;
}

bool latency_run(const Settings& s, const std::string& topic) {
    const uint32_t count = std::max(s.rate * 5, 100u);
    const auto interval = std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(1.0 / s.rate));
    std::vector<double> latencies;
    std::atomic<bool> producer_done{false};
    double took = 0;
    // The first message only makes sure that the consumer is listening.
    client::Client(s.broker).produce(topic, 0, {Record{}});
    std::atomic<bool> consumer_ready{false};

    const auto produce = [&] {
        while (!consumer_ready) std::this_thread::sleep_for(milliseconds(1));
        client::Client broker(s.broker);
        broker.ping();
        const Clock::time_point start = Clock::now();
        for (uint32_t i = 0; i < count; ++i) {
            // Timed from when the message was due, not from when it could be
            // sent: otherwise a slow broker would hide its own delays.
            const Clock::time_point due = start + i * interval;
            std::this_thread::sleep_until(due);
            Record record;
            record.value.resize(std::max<size_t>(s.size, sizeof(int64_t)), 'x');
            store_le(record.value.data(), static_cast<int64_t>(due.time_since_epoch().count()));
            broker.produce(topic, 0, {std::move(record)});
        }
        took = seconds_since(start);
    };
    const auto consume = [&] {
        client::ConsumerOptions options;
        options.client = s.broker;
        options.group = "bench";
        options.topic = topic;
        client::Consumer consumer(options);
        Clock::time_point give_up = Clock::time_point::max();
        while (latencies.size() < count && Clock::now() < give_up) {
            for (const client::Message& m : consumer.poll()) {
                const Clock::time_point now = Clock::now();
                if (m.record.offset > 0) {
                    const Clock::time_point due{Clock::duration(load_le<int64_t>(m.record.value.data()))};
                    latencies.push_back(ms(now - due));
                }
                consumer.commit(m);
            }
            consumer_ready = true;
            if (producer_done && give_up == Clock::time_point::max()) give_up = Clock::now() + std::chrono::seconds(10);
        }
    };
    run_threads(2, [&](uint32_t role) {
        // Whatever happens to one side, the other must not wait for it for ever.
        std::atomic<bool>& finished = role == 0 ? producer_done : consumer_ready;
        try {
            role == 0 ? produce() : consume();
        } catch (...) {
            finished = true;
            throw;
        }
        finished = true;
    });
    if (latencies.size() != count) {
        std::printf("  check                  FAILED: sent %u single messages, received %zu\n", count,
                    latencies.size());
        return false;
    }
    print_latency("producer to consumer", std::move(latencies));
    std::printf("  %-22s asked for %u messages/s, sent %.0f/s\n", "rate", s.rate, count / took);
    return true;
}

int run(const Settings& s) {
    const std::string name = "bench-" + std::to_string(::getpid()) + "-" +
                             std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
    client::Client admin(s.broker);
    protocol::TopicConfig config;
    config.partitions = s.partitions;
    admin.create_topic(name, config);
    admin.create_topic(name + "-latency");

    std::printf("Throughput: %llu messages of %u bytes, batches of %u, %u partitions, %u producers, %u consumers\n",
                static_cast<unsigned long long>(s.messages), s.size, s.batch, s.partitions, s.producers, s.consumers);
    std::fflush(stdout);
    produce_run(s, name);
    std::fflush(stdout);
    bool good = consume_run(s, name);

    std::printf("Latency: single messages of %u bytes at %u per second\n", std::max<uint32_t>(s.size, sizeof(int64_t)),
                s.rate);
    std::fflush(stdout);
    good = latency_run(s, name + "-latency") && good;
    std::printf(
        "Note: the messages read back were written moments before, so they come from memory, not from the disk.\n"
        "MB = 1,000,000 bytes of message content. How safe a confirmed message is depends on the broker's --fsync.\n");
    return good ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        return run(parse(argc, argv));
    } catch (const UsageError& e) {
        std::cerr << "minikafka-bench: " << e.what() << "\nTry 'minikafka-bench --help'.\n";
        return 2;
    } catch (const std::exception& e) {
        std::fflush(stdout);
        std::cerr << "minikafka-bench: " << e.what() << '\n';
        return 1;
    }
}
