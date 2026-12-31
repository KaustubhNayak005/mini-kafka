#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>
#include <set>

#include "client/consumer.h"
#include "client/producer.h"
#include "test_broker.h"

using namespace mk;
using namespace mk::client;
using namespace mk::test;
using namespace std::chrono_literals;

namespace {

using Clock = std::chrono::steady_clock;
using Values = std::vector<std::string>;

// Broker, producer and consumers together, over real connections.
class EndToEnd : public testing::Test {
protected:
    EndToEnd() { start_broker(); }

    void start_broker(uint16_t port = 0) {
        BrokerOptions options = TestBroker::options_for(dir_.path());
        options.log = log_;
        options.retention_interval = 10ms;
        broker_ = std::make_unique<TestBroker>(options, port);
    }

    void create_topic(const std::string& name, uint32_t partitions = 1, uint32_t max_attempts = 5,
                      uint32_t retry_backoff_ms = 1) {
        broker_->client().create_topic(name, {partitions, max_attempts, retry_backoff_ms});
    }

    void produce(const std::string& topic, uint32_t partition, const Values& values) {
        std::vector<Record> records;
        for (const std::string& value : values) records.push_back(make_record(value));
        broker_->client().produce(topic, partition, std::move(records));
    }

    ConsumerOptions group(const std::string& topic, uint32_t index = 0, uint32_t count = 1) const {
        ConsumerOptions options;
        options.client = broker_->client_options();
        options.group = "group";
        options.topic = topic;
        options.member_index = index;
        options.member_count = count;
        options.max_wait = 100ms;
        return options;
    }

    // Polls until `count` messages have come or it takes suspiciously long.
    static std::vector<Message> take(Consumer& consumer, size_t count) {
        std::vector<Message> all;
        const auto deadline = Clock::now() + 20s;
        while (all.size() < count && Clock::now() < deadline) {
            for (Message& message : consumer.poll()) all.push_back(std::move(message));
        }
        return all;
    }

    static Values values_of(const std::vector<Message>& messages) {
        Values values;
        for (const Message& message : messages) values.push_back(message.record.value);
        return values;
    }

    static Values numbers(int from, int to) {
        Values values;
        for (int i = from; i < to; ++i) values.push_back(std::to_string(i));
        return values;
    }

    static std::string header(const Record& record, const std::string& name) {
        for (const Header& h : record.headers) {
            if (h.name == name) return h.value;
        }
        return "<missing>";
    }

    TempDir dir_;
    LogOptions log_ = [] {
        LogOptions options;
        options.fsync = FsyncMode::kNever;
        return options;
    }();
    std::unique_ptr<TestBroker> broker_;
};

}  // namespace

TEST_F(EndToEnd, DeliversEverythingInOrder) {
    create_topic("t", 3);
    ProducerOptions options;
    options.client = broker_->client_options();
    options.batch_records = 50;
    Producer producer("t", options);
    for (int i = 0; i < 3000; ++i) producer.send(std::to_string(i));
    producer.flush();

    Consumer consumer(group("t"));
    const std::vector<Message> all = take(consumer, 3000);
    ASSERT_EQ(all.size(), 3000u);
    EXPECT_THAT(consumer.partitions(), testing::ElementsAre(0, 1, 2));
    std::map<uint32_t, int> last;
    for (const Message& m : all) {
        // Spread one by one over three partitions, so each has every third.
        const int value = std::stoi(m.record.value);
        const auto it = last.emplace(m.partition, value - 3).first;
        EXPECT_EQ(value, it->second + 3);
        it->second = value;
    }
    EXPECT_TRUE(consumer.poll().empty());
}

TEST_F(EndToEnd, ContinuesFromTheCommitAfterConsumerAndBrokerRestart) {
    create_topic("t");
    produce("t", 0, numbers(0, 10));
    {
        Consumer consumer(group("t"));
        const std::vector<Message> all = take(consumer, 10);
        ASSERT_EQ(all.size(), 10u);
        consumer.commit(all[3]);
    }
    {
        // The rest was read but never committed, so it comes again.
        Consumer consumer(group("t"));
        EXPECT_EQ(values_of(take(consumer, 6)), numbers(4, 10));
    }
    broker_.reset();
    start_broker();
    Consumer consumer(group("t"));
    const std::vector<Message> all = take(consumer, 6);
    EXPECT_EQ(values_of(all), numbers(4, 10));
    consumer.commit(all.back());
    produce("t", 0, {"new"});
    EXPECT_EQ(values_of(take(consumer, 1)), Values{"new"});
}

TEST_F(EndToEnd, GroupsDoNotAffectEachOther) {
    create_topic("t");
    produce("t", 0, numbers(0, 5));
    ConsumerOptions other = group("t");
    other.group = "other";
    Consumer a(group("t"));
    Consumer b(other);
    a.commit(take(a, 5).back());
    EXPECT_EQ(values_of(take(b, 5)), numbers(0, 5));
}

TEST_F(EndToEnd, TwoMembersShareThePartitions) {
    create_topic("t", 5);
    for (uint32_t p = 0; p < 5; ++p)
        produce("t", p, numbers(static_cast<int>(p) * 100, static_cast<int>(p) * 100 + 20));
    Consumer even(group("t", 0, 2));
    Consumer odd(group("t", 1, 2));
    const std::vector<Message> from_even = take(even, 60);
    const std::vector<Message> from_odd = take(odd, 40);
    EXPECT_THAT(even.partitions(), testing::ElementsAre(0, 2, 4));
    EXPECT_THAT(odd.partitions(), testing::ElementsAre(1, 3));
    std::set<std::string> distinct;
    for (const auto* part : {&from_even, &from_odd}) {
        for (const Message& m : *part) EXPECT_TRUE(distinct.insert(m.record.value).second) << m.record.value;
    }
    EXPECT_EQ(distinct.size(), 100u);
}

TEST_F(EndToEnd, SamePlaceInTheGroupIsRefusedUntilItsOwnerLeaves) {
    create_topic("t");
    produce("t", 0, numbers(0, 4));
    auto first = std::make_unique<Consumer>(group("t"));
    first->commit(take(*first, 4)[1]);

    ConsumerOptions impatient = group("t");
    impatient.rejoin_timeout = 30ms;
    Consumer second(impatient);
    EXPECT_EQ(error_of([&] { second.poll(); }), ErrorCode::kPartitionOwned);

    first.reset();
    ASSERT_TRUE(eventually([&] { return broker_->connection_count() == 1; }));
    EXPECT_EQ(values_of(take(second, 2)), numbers(2, 4));
}

TEST_F(EndToEnd, TakesOverFromAConsumerThatIsJustLeaving) {
    create_topic("t");
    produce("t", 0, {"m"});
    for (int i = 0; i < 20; ++i) {
        // The broker may still be busy releasing the previous one.
        Consumer consumer(group("t"));
        EXPECT_EQ(values_of(take(consumer, 1)), Values{"m"}) << "round " << i;
    }
}

TEST_F(EndToEnd, MoreMembersThanPartitions) {
    create_topic("t");
    produce("t", 0, {"m"});
    Consumer idle(group("t", 1, 2));
    EXPECT_TRUE(idle.poll().empty());
    EXPECT_TRUE(idle.partitions().empty());
    Consumer working(group("t", 0, 2));
    EXPECT_EQ(take(working, 1).size(), 1u);
}

TEST_F(EndToEnd, WaitingConsumerGetsANewMessageWithoutDelay) {
    create_topic("t", 2);
    ConsumerOptions options = group("t");
    options.max_wait = 30s;
    Consumer consumer(options);
    std::thread later([&] {
        std::this_thread::sleep_for(50ms);
        produce("t", 1, {"finally"});
    });
    const auto start = Clock::now();
    EXPECT_EQ(values_of(consumer.poll()), Values{"finally"});
    EXPECT_LT(Clock::now() - start, 10s);  // far less than max_wait; generous for slow machines
    later.join();
}

TEST_F(EndToEnd, FailingMessageIsRetriedThenDeadLetteredInOrder) {
    create_topic("t", 2, 3);
    std::vector<Record> records{make_record("before"), make_record("bad", "key"), make_record("after")};
    records[1].headers = {{"mine", "kept"}};
    records[1].timestamp_ms = 4321;
    broker_->client().produce("t", 1, records);

    Consumer consumer(group("t"));
    std::atomic<bool> stop{false};
    Values handled;
    consumer.run(
        [&](const Message& m) {
            handled.push_back(m.record.value);
            if (m.record.value == "bad") throw std::runtime_error("cannot parse");
            stop = m.record.value == "after";
        },
        stop);
    // Three attempts, and nothing overtakes the message while it is retried.
    EXPECT_EQ(handled, (Values{"before", "bad", "bad", "bad", "after"}));
    EXPECT_EQ(consumer.stats().processed, 2u);
    EXPECT_EQ(consumer.stats().failed, 3u);
    EXPECT_EQ(consumer.stats().dead_lettered, 1u);
    EXPECT_EQ(broker_->client().describe_group("group", "t").partitions.at(1).lag(), 0u);

    Consumer undertaker(group("t.dlq"));
    const std::vector<Message> dead = take(undertaker, 1);
    ASSERT_EQ(dead.size(), 1u);
    const Record& record = dead[0].record;
    EXPECT_EQ(record.value, "bad");
    EXPECT_EQ(record.key, "key");
    EXPECT_EQ(record.timestamp_ms, 4321);
    EXPECT_EQ(header(record, "mine"), "kept");
    EXPECT_EQ(header(record, "x-original-topic"), "t");
    EXPECT_EQ(header(record, "x-original-partition"), "1");
    EXPECT_EQ(header(record, "x-original-offset"), "1");
    EXPECT_EQ(header(record, "x-group"), "group");
    EXPECT_EQ(header(record, "x-attempts"), "3");
    EXPECT_EQ(header(record, "x-error"), "cannot parse");
}

TEST_F(EndToEnd, MessageThatRecoversIsNotDeadLettered) {
    create_topic("t", 1, 3);
    produce("t", 0, {"flaky", "next"});
    Consumer consumer(group("t"));
    std::atomic<bool> stop{false};
    int tries = 0;
    consumer.run(
        [&](const Message& m) {
            if (m.record.value == "flaky" && ++tries < 3) throw 42;  // not even an exception object
            stop = m.record.value == "next";
        },
        stop);
    EXPECT_EQ(tries, 3);
    EXPECT_EQ(consumer.stats().processed, 2u);
    EXPECT_EQ(consumer.stats().dead_lettered, 0u);
    EXPECT_EQ(broker_->client().list_topics().size(), 1u);
}

TEST_F(EndToEnd, OneFailingPartitionDoesNotHoldUpTheOthers) {
    create_topic("t", 3, 0, 60'000);  // retry for ever, after a minute
    produce("t", 0, {"bad", "stuck behind it"});
    produce("t", 1, numbers(0, 50));
    produce("t", 2, numbers(50, 100));
    Consumer consumer(group("t"));
    std::atomic<bool> stop{false};
    std::set<std::string> handled;
    const auto start = Clock::now();
    consumer.run(
        [&](const Message& m) {
            if (m.record.value == "bad") throw std::runtime_error("no");
            handled.insert(m.record.value);
            stop = handled.size() == 100;
        },
        stop);
    EXPECT_LT(Clock::now() - start, 30s);  // did not wait for the retry
    EXPECT_FALSE(handled.contains("stuck behind it"));
    EXPECT_EQ(consumer.stats().failed, 1u);
}

TEST_F(EndToEnd, FailuresAreRememberedAcrossARestart) {
    create_topic("t", 1, 3);
    produce("t", 0, {"bad", "good"});
    for (uint32_t attempt = 1; attempt <= 3; ++attempt) {
        Consumer consumer(group("t"));
        const std::vector<Message> messages = take(consumer, 1);
        ASSERT_EQ(messages.front().record.value, "bad");
        const protocol::NackResponse result = consumer.nack(messages.front(), "no");
        EXPECT_EQ(result.attempts, attempt);
        EXPECT_EQ(result.dead_lettered, attempt == 3);
        if (result.dead_lettered) {
            EXPECT_EQ(result.dead_letter_topic, "t.dlq");
            EXPECT_EQ(values_of(take(consumer, 1)), Values{"good"});
        }
        broker_.reset();
        start_broker();
    }
}

TEST_F(EndToEnd, PollRespectsThePauseAfterAFailure) {
    create_topic("t", 1, 5, 300);
    produce("t", 0, {"bad"});
    ConsumerOptions options = group("t");
    options.max_wait = 20s;
    Consumer consumer(options);
    const std::vector<Message> messages = consumer.poll();
    EXPECT_EQ(consumer.nack(messages.at(0), "no").retry_after_ms, 300u);
    const auto start = Clock::now();
    EXPECT_EQ(consumer.poll().at(0).record.value, "bad");
    EXPECT_GE(Clock::now() - start, 295ms);
    EXPECT_LT(Clock::now() - start, 15s);  // and not only after max_wait

    options.max_wait = 20ms;
    options.group = "impatient";
    Consumer impatient(options);
    impatient.nack(impatient.poll().at(0), "no");
    EXPECT_TRUE(impatient.poll().empty());
}

TEST_F(EndToEnd, StoppingSkipsNothingAndRepeatsNothing) {
    create_topic("t", 2);
    produce("t", 0, numbers(0, 40));
    produce("t", 1, numbers(40, 80));
    Consumer consumer(group("t"));
    std::map<std::string, int> seen;
    for (int run = 0; run < 8; ++run) {
        std::atomic<bool> stop{false};
        int handled = 0;
        consumer.run(
            [&](const Message& m) {
                ++seen[m.record.value];
                stop = ++handled == 10;
            },
            stop);
        EXPECT_EQ(handled, 10);
    }
    EXPECT_EQ(seen.size(), 80u);
    for (const auto& [value, times] : seen) EXPECT_EQ(times, 1) << value;
    uint64_t lag = 0;
    for (const auto& p : broker_->client().describe_group("group", "t").partitions) lag += p.lag();
    EXPECT_EQ(lag, 0u);
}

TEST_F(EndToEnd, StopEndsALongWait) {
    create_topic("t");
    ConsumerOptions options = group("t");
    options.max_wait = 60s;
    Consumer consumer(options);
    std::atomic<bool> stop{false};
    std::thread stopper([&] {
        std::this_thread::sleep_for(50ms);
        stop = true;
    });
    const auto start = Clock::now();
    consumer.run([](const Message&) {}, stop);
    EXPECT_LT(Clock::now() - start, 20s);
    stopper.join();
}

TEST_F(EndToEnd, ConsumerSurvivesABrokerRestart) {
    create_topic("t", 2);
    const uint16_t port = broker_->port();
    std::atomic<bool> stop{false};
    std::mutex mutex;
    std::map<uint32_t, Values> seen;
    std::atomic<size_t> distinct{0};
    std::thread consuming([&] {
        Consumer consumer(group("t"));
        consumer.run(
            [&](const Message& m) {
                std::lock_guard lock(mutex);
                Values& values = seen[m.partition];
                // A repeat after the restart is allowed. A gap is not.
                if (std::find(values.begin(), values.end(), m.record.value) != values.end()) return;
                values.push_back(m.record.value);
                ++distinct;
            },
            stop);
    });
    for (int round = 0; round < 3; ++round) {
        produce("t", 0, numbers(round * 100, round * 100 + 50));
        produce("t", 1, numbers(round * 100 + 50, round * 100 + 100));
        const auto expected = static_cast<size_t>(round + 1) * 100;
        EXPECT_TRUE(eventually([&] { return distinct == expected; }, 20s)) << "round " << round;
        broker_.reset();
        std::this_thread::sleep_for(20ms);
        start_broker(port);
    }
    stop = true;
    consuming.join();
    Values expected_first;
    for (int round = 0; round < 3; ++round) {
        for (const std::string& value : numbers(round * 100, round * 100 + 50)) expected_first.push_back(value);
    }
    EXPECT_EQ(seen[0], expected_first);
    EXPECT_EQ(seen[1].size(), 150u);
}

TEST_F(EndToEnd, RetentionMakesASlowConsumerSkip) {
    broker_.reset();
    log_.segment_bytes = 500;
    log_.retention_bytes = 1000;
    start_broker();
    create_topic("t");
    produce("t", 0, {"0"});
    Consumer consumer(group("t"));
    EXPECT_EQ(take(consumer, 1).size(), 1u);
    for (int i = 1; i < 100; ++i) produce("t", 0, {std::to_string(i)});
    Client client = broker_->client();
    uint64_t start = 0;
    // Wait until the clean-up has caught up with the last message.
    ASSERT_TRUE(eventually([&] {
        const uint64_t before = std::exchange(start, client.list_offsets("t", 0).start_offset);
        std::this_thread::sleep_for(50ms);
        return start > 1 && before == start;
    }));
    const std::vector<Message> rest = take(consumer, 100 - start);
    EXPECT_EQ(values_of(rest), numbers(static_cast<int>(start), 100));
    EXPECT_EQ(consumer.stats().skipped, start - 1);
}

TEST_F(EndToEnd, MessageDeletedWhileItsHandlerIsBusy) {
    broker_.reset();
    log_.segment_bytes = 500;
    log_.retention_bytes = 1000;
    start_broker();
    create_topic("t", 1, 2);
    produce("t", 0, {"old and bad"});
    Consumer consumer(group("t"));
    std::atomic<bool> stop{false};
    std::string last;
    consumer.run(
        [&](const Message& m) {
            last = m.record.value;
            stop = last == "99";
            if (last != "old and bad") return;
            for (int i = 1; i < 100; ++i) produce("t", 0, {std::to_string(i)});
            EXPECT_TRUE(eventually([&] { return broker_->client().list_offsets("t", 0).start_offset > 0; }));
            throw std::runtime_error("too late anyway");
        },
        stop);
    EXPECT_EQ(last, "99");
    EXPECT_EQ(consumer.stats().dead_lettered, 0u);
    EXPECT_GT(consumer.stats().skipped, 0u);
}

TEST_F(EndToEnd, ManyProducersAndAGroupOfConsumers) {
    constexpr int kProducers = 4;
    constexpr int kEach = 500;
    constexpr uint32_t kConsumers = 3;
    create_topic("t", 6);
    std::atomic<bool> stop{false};
    std::mutex mutex;
    std::map<std::string, int> seen;
    std::atomic<int> total{0};
    std::vector<std::thread> threads;
    for (uint32_t c = 0; c < kConsumers; ++c) {
        threads.emplace_back([&, c] {
            Consumer consumer(group("t", c, kConsumers));
            consumer.run(
                [&](const Message& m) {
                    std::lock_guard lock(mutex);
                    ++seen[m.record.value];
                    ++total;
                },
                stop);
        });
    }
    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p] {
            ProducerOptions options;
            options.client = broker_->client_options();
            options.batch_records = 20;
            Producer producer("t", options);
            for (int i = 0; i < kEach; ++i) producer.send(std::to_string(p) + "/" + std::to_string(i));
            producer.flush();
        });
    }
    for (std::thread& thread : producers) thread.join();
    EXPECT_TRUE(eventually([&] { return total >= kProducers * kEach; }, 30s));
    stop = true;
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(seen.size(), static_cast<size_t>(kProducers * kEach));
    EXPECT_EQ(total, kProducers * kEach);  // no failures, so no repeats either
}
