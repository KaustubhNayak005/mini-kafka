#include "client/client.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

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

UniqueFd listen_anywhere(uint16_t& port) {
    UniqueFd fd(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t size = sizeof address;
    if (::bind(fd.get(), reinterpret_cast<sockaddr*>(&address), size) != 0 || ::listen(fd.get(), 16) != 0 ||
        ::getsockname(fd.get(), reinterpret_cast<sockaddr*>(&address), &size) != 0) {
        throw_errno("listen");
    }
    port = ntohs(address.sin_port);
    return fd;
}

// Nothing listens here: it was free a moment ago and is not handed out again soon.
uint16_t unused_port() {
    uint16_t port = 0;
    listen_anywhere(port);
    return port;
}

const std::string kHangUp = "<hang up>";
const std::string kSilence = "<silence>";

// Stands in for a broker that misbehaves. The script gets every request (its
// header and body) and says which bytes to send back.
class FakeBroker {
public:
    using Script = std::function<std::string(const protocol::RequestHeader&, ByteReader&)>;

    explicit FakeBroker(Script script) : script_(std::move(script)), listener_(listen_anywhere(port_)) {
        thread_ = std::thread([this] { serve(); });
    }
    ~FakeBroker() {
        stopping_ = true;
        thread_.join();
    }

    ClientOptions client_options() const {
        ClientOptions options;
        options.port = port_;
        options.request_timeout = 10s;
        return options;
    }

private:
    bool readable(int fd) {
        while (!stopping_) {
            pollfd p{fd, POLLIN, 0};
            if (::poll(&p, 1, 10) > 0) return true;
        }
        return false;
    }

    std::string receive(int fd, size_t size) {
        std::string data(size, '\0');
        size_t have = 0;
        while (have < size && readable(fd)) {
            const ssize_t got = ::recv(fd, data.data() + have, size - have, 0);
            if (got <= 0) break;
            have += static_cast<size_t>(got);
        }
        data.resize(have);
        return data;
    }

    void serve() {
        while (readable(listener_.get())) {
            const UniqueFd peer(::accept(listener_.get(), nullptr, nullptr));
            while (true) {
                const std::string size = receive(peer.get(), 4);
                if (size.size() < 4) break;
                const std::string frame = receive(peer.get(), load_le<uint32_t>(size.data()));
                ByteReader r(frame);
                const auto header = protocol::RequestHeader::decode(r);
                const std::string answer = script_(header, r);
                if (answer == kHangUp) break;
                if (answer == kSilence) continue;
                if (::send(peer.get(), answer.data(), answer.size(), MSG_NOSIGNAL) < 0) break;
            }
        }
    }

    Script script_;
    uint16_t port_ = 0;
    UniqueFd listener_;
    std::atomic<bool> stopping_{false};
    std::thread thread_;
};

template <typename F>
std::string connection_error_of(F&& action) {
    try {
        action();
    } catch (const ConnectionError& e) {
        return e.what();
    }
    return "<no connection error>";
}

std::string fetch_frame(uint32_t id, uint32_t partition, uint64_t end_offset, const std::string& records) {
    ByteWriter w;
    w.num<uint32_t>(0);
    protocol::ResponseHeader{id, ErrorCode::kNone}.encode(w);
    w.num<uint32_t>(1);
    protocol::FetchedPartition{partition, ErrorCode::kNone, 0, end_offset, ""}.encode_without_records(
        w, static_cast<uint32_t>(records.size()));
    w.raw(records);
    protocol::finish_frame(w);
    return w.take();
}

std::string joined_frame(uint32_t id, uint64_t offset, uint32_t attempts) {
    protocol::JoinGroupResponse joined;
    joined.assignments = {{0, offset, attempts}};
    return protocol::response_frame(id, joined);
}

std::string encoded(uint64_t offset, const std::string& value) {
    Record record = make_record(value);
    record.offset = offset;
    std::string bytes;
    encode_record(bytes, record);
    return bytes;
}

BrokerOptions fast(const std::filesystem::path& dir) {
    BrokerOptions options = TestBroker::options_for(dir);
    options.log.fsync = FsyncMode::kNever;
    return options;
}

std::vector<Record> read_partition(Client& client, const std::string& topic, uint32_t partition) {
    std::vector<Record> all;
    protocol::FetchRequest request;
    request.topic = topic;
    request.max_bytes = 1 << 20;
    request.positions = {{partition, 0}};
    const uint64_t end = client.list_offsets(topic, partition).end_offset;
    while (all.size() < end) {
        const auto response = client.fetch(request);
        for (Record& record : decode_records(response.partitions.at(0).records)) all.push_back(std::move(record));
        request.positions[0].offset = all.size();
    }
    return all;
}

std::vector<std::string> values_of(const std::vector<Record>& records) {
    std::vector<std::string> values;
    for (const Record& record : records) values.push_back(record.value);
    return values;
}

class ClientTest : public testing::Test {
protected:
    ClientTest() : broker_(std::make_unique<TestBroker>(fast(dir_.path()))) {}

    ProducerOptions producer_options() const {
        ProducerOptions options;
        options.client = broker_->client_options();
        options.retry_backoff = 5ms;
        return options;
    }

    TempDir dir_;
    std::unique_ptr<TestBroker> broker_;
};

using ProducerTest = ClientTest;

}  // namespace

TEST_F(ClientTest, EveryAdministrativeCall) {
    Client client = broker_->client();
    client.ping();
    client.create_topic("orders", {3, 7, 20});
    client.create_topic("plain");
    EXPECT_EQ(client.list_topics().size(), 2u);
    EXPECT_EQ(client.describe_topic("orders").config, (protocol::TopicConfig{3, 7, 20}));
    EXPECT_EQ(client.describe_topic("plain").config, protocol::TopicConfig{});

    EXPECT_EQ(client.produce("orders", 2, {make_record("a"), make_record("b")}), 0u);
    EXPECT_EQ(client.produce("orders", 2, {make_record("c")}), 2u);
    EXPECT_EQ(client.list_offsets("orders", 2).end_offset, 3u);
    EXPECT_EQ(client.list_offsets("orders", 0).end_offset, 0u);
    EXPECT_EQ(client.describe_group("nobody", "orders").partitions.size(), 3u);
}

TEST_F(ClientTest, RefusalsCarryTheReasonAndKeepTheConnection) {
    Client client = broker_->client();
    EXPECT_EQ(error_of([&] { client.describe_topic("missing"); }), ErrorCode::kUnknownTopic);
    client.create_topic("t");
    protocol::JoinGroupRequest join;
    join.group = "g";
    join.topic = "t";
    client.join_group(join);
    try {
        client.create_topic("t");
        FAIL() << "expected an error";
    } catch (const Error& e) {
        EXPECT_EQ(e.code(), ErrorCode::kTopicExists);
        EXPECT_THAT(e.what(), testing::HasSubstr("t"));
    }
    EXPECT_EQ(error_of([&] { client.produce("t", 9, {make_record("x")}); }), ErrorCode::kInvalidArgument);
    // Only the connection that joined may commit, so this one is still the same.
    protocol::CommitRequest commit;
    commit.group = "g";
    commit.topic = "t";
    EXPECT_NO_THROW(client.commit(commit));
}

TEST_F(ClientTest, ReconnectsAfterTheBrokerRestarts) {
    Client client = broker_->client();
    client.create_topic("t");
    const uint16_t port = broker_->port();
    broker_.reset();
    EXPECT_NE(connection_error_of([&] { client.ping(); }), "<no connection error>");
    EXPECT_THAT(connection_error_of([&] { client.ping(); }), testing::HasSubstr("cannot connect to 127.0.0.1"));
    broker_ = std::make_unique<TestBroker>(fast(dir_.path()), port);
    EXPECT_EQ(client.describe_topic("t").name, "t");
}

TEST_F(ClientTest, LargeMessagesBothWays) {
    Client client = broker_->client();
    client.create_topic("t");
    const std::string big(1'000'000, 'b');
    for (int i = 0; i < 5; ++i) client.produce("t", 0, {make_record(big, std::to_string(i))});
    const std::vector<Record> all = read_partition(client, "t", 0);
    ASSERT_EQ(all.size(), 5u);
    for (size_t i = 0; i < 5; ++i) {
        EXPECT_EQ(all[i].key, std::to_string(i));
        EXPECT_TRUE(all[i].value == big);  // EXPECT_EQ would print a megabyte
    }
    EXPECT_EQ(error_of([&] { client.produce("t", 0, {make_record(std::string(2'000'000, 'x'))}); }),
              ErrorCode::kMessageTooLarge);
    EXPECT_NO_THROW(client.ping());
}

TEST_F(ClientTest, ALongPollMayTakeLongerThanTheRequestTimeout) {
    ClientOptions options = broker_->client_options();
    options.request_timeout = 1s;
    Client client(options);
    client.create_topic("t");
    protocol::FetchRequest request;
    request.topic = "t";
    request.max_wait_ms = 1500;
    request.max_bytes = 1000;
    request.positions = {{0, 0}};
    const auto start = std::chrono::steady_clock::now();
    EXPECT_TRUE(client.fetch(request).partitions.at(0).records.empty());
    EXPECT_GE(std::chrono::steady_clock::now() - start, 1500ms);
}

TEST(ClientErrors, NobodyListening) {
    ClientOptions options;
    options.port = unused_port();
    Client client(options);
    EXPECT_THAT(connection_error_of([&] { client.ping(); }), testing::HasSubstr("Connection refused"));
}

// Whatever a broken broker sends, the client reports it, and the next call
// starts afresh on a new connection.
TEST(ClientErrors, NonsenseAnswersAreReportedAndDoNotPoisonTheNextCall) {
    const auto good = [](uint32_t id) { return protocol::response_frame(id, protocol::Empty{}); };
    const std::vector<std::pair<std::string, FakeBroker::Script>> cases{
        {"text", [](const auto&, auto&) { return std::string("HTTP/1.1 400 Bad Request\r\n\r\n"); }},
        {"tiny frame", [](const auto&, auto&) { return std::string("\x02\0\0\0ab", 6); }},
        {"wrong id", [&](const auto& h, auto&) { return good(h.correlation_id + 1); }},
        {"trailing bytes",
         [](const auto& h, auto&) { return protocol::response_frame(h.correlation_id, protocol::ProduceResponse{5}); }},
        {"error without its text",
         [](const auto& h, auto&) {
             ByteWriter w;
             w.num<uint32_t>(0);
             protocol::ResponseHeader{h.correlation_id, ErrorCode::kInternal}.encode(w);
             protocol::finish_frame(w);
             return w.take();
         }},
        {"hang up", [](const auto&, auto&) { return kHangUp; }},
    };
    for (const auto& [name, bad] : cases) {
        SCOPED_TRACE(name);
        std::atomic<int> requests{0};
        const FakeBroker broker([&, script = bad](const protocol::RequestHeader& h, ByteReader& r) {
            return ++requests == 1 ? script(h, r) : good(h.correlation_id);
        });
        Client client(broker.client_options());
        EXPECT_NE(connection_error_of([&] { client.ping(); }), "<no connection error>");
        EXPECT_NO_THROW(client.ping());
        EXPECT_EQ(requests, 2);
    }
}

TEST(ClientErrors, AnswerThatStopsHalfWay) {
    const FakeBroker broker([](const protocol::RequestHeader& h, ByteReader&) {
        // Promises more than it sends. Only the time limit can end this.
        return protocol::response_frame(h.correlation_id, protocol::ProduceResponse{5}).substr(0, 9);
    });
    ClientOptions options = broker.client_options();
    options.request_timeout = 100ms;
    Client client(options);
    EXPECT_EQ(connection_error_of([&] { client.ping(); }), "no answer in time");
}

TEST(ClientErrors, BrokerThatNeverAnswers) {
    const FakeBroker broker([](const auto&, auto&) { return kSilence; });
    ClientOptions options = broker.client_options();
    options.request_timeout = 100ms;
    Client client(options);
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(connection_error_of([&] { client.ping(); }), "no answer in time");
    EXPECT_GE(std::chrono::steady_clock::now() - start, 100ms);
}

TEST(ClientErrors, LateAnswerIsNotTakenForTheNextOne) {
    std::atomic<int> requests{0};
    const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader&) {
        if (++requests == 1) std::this_thread::sleep_for(200ms);
        return protocol::response_frame(h.correlation_id, protocol::ProduceResponse{static_cast<uint64_t>(requests)});
    });
    ClientOptions options = broker.client_options();
    options.request_timeout = 50ms;
    Client impatient(options);
    EXPECT_EQ(connection_error_of([&] { impatient.produce("t", 0, {}); }), "no answer in time");
    std::this_thread::sleep_for(250ms);
    EXPECT_EQ(impatient.produce("t", 0, {}), 2u);
}

TEST_F(ProducerTest, SameKeySamePartitionInOrder) {
    broker_->client().create_topic("t", {4, 5, 1000});
    ProducerOptions options = producer_options();
    options.batch_records = 7;
    Producer producer("t", options);
    for (int i = 0; i < 300; ++i) producer.send(std::to_string(i), "key-" + std::to_string(i % 10));
    producer.flush();
    EXPECT_EQ(producer.confirmed(), 300u);

    Client client = broker_->client();
    std::map<std::string, std::set<uint32_t>> partitions_of;
    std::map<std::string, std::vector<int>> values;
    for (uint32_t p = 0; p < 4; ++p) {
        for (const Record& record : read_partition(client, "t", p)) {
            partitions_of[record.key].insert(p);
            values[record.key].push_back(std::stoi(record.value));
        }
    }
    ASSERT_EQ(values.size(), 10u);
    std::set<uint32_t> used;
    for (const auto& [key, numbers] : values) {
        EXPECT_EQ(partitions_of[key].size(), 1u) << key;
        used.merge(partitions_of[key]);
        ASSERT_EQ(numbers.size(), 30u) << key;
        for (size_t i = 1; i < numbers.size(); ++i) EXPECT_EQ(numbers[i], numbers[i - 1] + 10) << key;
    }
    EXPECT_GT(used.size(), 1u);
}

TEST_F(ProducerTest, WithoutKeysPartitionsFillEvenly) {
    broker_->client().create_topic("t", {4, 5, 1000});
    Producer producer("t", producer_options());
    for (int i = 0; i < 100; ++i) producer.send("x");
    producer.flush();
    Client client = broker_->client();
    for (uint32_t p = 0; p < 4; ++p) EXPECT_EQ(client.list_offsets("t", p).end_offset, 25u);
}

TEST_F(ProducerTest, SendsWhenABatchIsFull) {
    Client client = broker_->client();
    client.create_topic("t");
    ProducerOptions options = producer_options();
    options.batch_records = 10;
    options.batch_bytes = 5000;
    Producer producer("t", options);
    for (int i = 0; i < 9; ++i) producer.send("x");
    EXPECT_EQ(producer.confirmed(), 0u);
    EXPECT_EQ(client.list_offsets("t", 0).end_offset, 0u);
    producer.send("x");
    EXPECT_EQ(producer.confirmed(), 10u);
    EXPECT_EQ(client.list_offsets("t", 0).end_offset, 10u);

    producer.send(std::string(2000, 'x'));
    EXPECT_EQ(producer.confirmed(), 10u);
    producer.send(std::string(3000, 'x'));  // now it is the bytes
    EXPECT_EQ(producer.confirmed(), 12u);
}

TEST_F(ProducerTest, FlushSendsTheRestOnce) {
    Client client = broker_->client();
    client.create_topic("t");
    Producer producer("t", producer_options());
    producer.flush();
    Record record = make_record("full record", "k");
    record.headers = {{"h", "1"}};
    record.timestamp_ms = 1234;
    producer.send(record);
    producer.flush();
    producer.flush();
    const std::vector<Record> all = read_partition(client, "t", 0);
    ASSERT_EQ(all.size(), 1u);
    EXPECT_EQ(all[0], record);
    { Producer("t", producer_options()).send("dropped with its producer"); }
    EXPECT_EQ(client.list_offsets("t", 0).end_offset, 1u);
}

TEST_F(ProducerTest, KeepsTryingWhileTheBrokerRestarts) {
    broker_->client().create_topic("t");
    ProducerOptions options = producer_options();
    options.retries = 12;
    Producer producer("t", options);
    producer.send("before");
    producer.flush();
    const uint16_t port = broker_->port();
    broker_.reset();
    std::thread restart([&] {
        std::this_thread::sleep_for(100ms);
        broker_ = std::make_unique<TestBroker>(fast(dir_.path()), port);
    });
    producer.send("after");
    producer.flush();
    restart.join();
    EXPECT_EQ(producer.confirmed(), 2u);
    Client client = broker_->client();
    EXPECT_EQ(values_of(read_partition(client, "t", 0)), (std::vector<std::string>{"before", "after"}));
}

TEST_F(ProducerTest, GivingUpKeepsTheMessagesForAnotherTry) {
    broker_->client().create_topic("t", {2, 5, 1000});
    ProducerOptions options = producer_options();
    options.retries = 1;
    options.batch_records = 2;
    Producer producer("t", options);
    producer.send("0");
    producer.send("1");
    producer.flush();
    const uint16_t port = broker_->port();
    broker_.reset();
    int failed_sends = 0;
    for (int i = 2; i < 10; ++i) {
        failed_sends += connection_error_of([&] { producer.send(std::to_string(i)); }) != "<no connection error>";
    }
    EXPECT_GT(failed_sends, 0);
    EXPECT_NE(connection_error_of([&] { producer.flush(); }), "<no connection error>");
    EXPECT_EQ(producer.confirmed(), 2u);

    broker_ = std::make_unique<TestBroker>(fast(dir_.path()), port);
    producer.flush();
    EXPECT_EQ(producer.confirmed(), 10u);
    Client client = broker_->client();
    EXPECT_EQ(values_of(read_partition(client, "t", 0)), (std::vector<std::string>{"0", "2", "4", "6", "8"}));
    EXPECT_EQ(values_of(read_partition(client, "t", 1)), (std::vector<std::string>{"1", "3", "5", "7", "9"}));
}

TEST_F(ProducerTest, MessagesSentBeforeTheBrokerIsUpAreKept) {
    broker_->client().create_topic("t");
    const uint16_t port = broker_->port();
    ProducerOptions options = producer_options();
    options.retries = 0;
    broker_.reset();
    Producer producer("t", options);
    EXPECT_NE(connection_error_of([&] { producer.send("early"); }), "<no connection error>");
    broker_ = std::make_unique<TestBroker>(fast(dir_.path()), port);
    producer.send("late");
    producer.flush();
    Client client = broker_->client();
    EXPECT_EQ(values_of(read_partition(client, "t", 0)), (std::vector<std::string>{"early", "late"}));
}

TEST_F(ProducerTest, RefusalsAreNotRetriedAndDoNotHoldUpOtherPartitions) {
    ProducerOptions options = producer_options();
    options.retry_backoff = 1h;  // a retry would never come back
    EXPECT_EQ(error_of([&] { Producer("missing", options).send("x"); }), ErrorCode::kUnknownTopic);

    Client client = broker_->client();
    client.create_topic("t", {2, 5, 1000});
    options.batch_bytes = 100'000'000;
    Producer producer("t", options);
    producer.send(std::string(2'000'000, 'x'));  // partition 0: larger than the broker allows
    producer.send("fine");                       // partition 1
    EXPECT_EQ(error_of([&] { producer.flush(); }), ErrorCode::kMessageTooLarge);
    EXPECT_EQ(producer.confirmed(), 1u);
    EXPECT_EQ(client.list_offsets("t", 1).end_offset, 1u);
}

// The broker saved the batch but its answer got lost. The producer cannot know
// that and sends it again: at-least-once.
TEST(ProducerErrors, LostAnswerIsRetriedAndCountedOnce) {
    std::mutex mutex;
    std::vector<std::vector<Record>> batches;
    const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader& r) {
        if (h.api == protocol::Api::kDescribeTopic) {
            return protocol::response_frame(h.correlation_id, protocol::TopicInfo{"t", {}});
        }
        std::lock_guard lock(mutex);
        batches.push_back(protocol::ProduceRequest::decode(r).records);
        if (batches.size() == 1) return kHangUp;
        return protocol::response_frame(h.correlation_id, protocol::ProduceResponse{0});
    });
    ProducerOptions options;
    options.client = broker.client_options();
    options.retry_backoff = 1ms;
    Producer producer("t", options);
    producer.send("a");
    producer.send("b");
    producer.flush();
    EXPECT_EQ(producer.confirmed(), 2u);
    std::lock_guard lock(mutex);
    ASSERT_EQ(batches.size(), 2u);
    EXPECT_EQ(batches[0], batches[1]);
}

namespace {

ConsumerOptions fake_group(const FakeBroker& broker) {
    ConsumerOptions options;
    options.client = broker.client_options();
    options.group = "g";
    options.topic = "t";
    options.max_wait = 20ms;
    options.rejoin_timeout = 5s;
    return options;
}

}  // namespace

// If the connection breaks during a nack, the consumer must find out whether
// that failure was counted. Otherwise one failure could use up two attempts.
TEST(ConsumerErrors, NackThatLostItsAnswerIsCountedOnce) {
    for (const bool counted : {true, false}) {
        SCOPED_TRACE(counted ? "the broker counted it" : "the broker never saw it");
        std::atomic<int> joins{0};
        std::atomic<int> nacks{0};
        const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader&) {
            if (h.api == protocol::Api::kJoinGroup) {
                const uint32_t attempts = ++joins == 2 && counted ? 2 : 1;
                return joined_frame(h.correlation_id, 5, attempts);
            }
            if (h.api == protocol::Api::kFetch) return fetch_frame(h.correlation_id, 0, 6, encoded(5, "bad"));
            if (++nacks == 1) return kHangUp;
            protocol::NackResponse response;
            response.attempts = 2;
            return protocol::response_frame(h.correlation_id, response);
        });
        Consumer consumer(fake_group(broker));
        const std::vector<Message> messages = consumer.poll();
        ASSERT_EQ(messages.size(), 1u);
        const protocol::NackResponse result = consumer.nack(messages[0], "failed");
        EXPECT_EQ(result.attempts, 2u);
        EXPECT_FALSE(result.dead_lettered);
        EXPECT_EQ(nacks, counted ? 1 : 2);
        EXPECT_EQ(consumer.stats().failed, 1u);
        EXPECT_EQ(consumer.poll().at(0).record.offset, 5u);
    }
}

TEST(ConsumerErrors, NackThatDeadLetteredBeforeTheConnectionBroke) {
    std::atomic<int> joins{0};
    std::atomic<int> nacks{0};
    const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader&) {
        if (h.api == protocol::Api::kJoinGroup) return joined_frame(h.correlation_id, ++joins == 1 ? 5 : 6, 0);
        if (h.api == protocol::Api::kFetch) return fetch_frame(h.correlation_id, 0, 6, encoded(5, "bad"));
        ++nacks;
        return kHangUp;
    });
    Consumer consumer(fake_group(broker));
    const protocol::NackResponse result = consumer.nack(consumer.poll().at(0), "failed");
    EXPECT_TRUE(result.dead_lettered);
    EXPECT_EQ(result.dead_letter_topic, "t.dlq");
    EXPECT_EQ(nacks, 1);
    EXPECT_EQ(consumer.stats().dead_lettered, 1u);
}

TEST(ConsumerErrors, CommitThatLostItsAnswerIsRepeatedOnlyIfNeeded) {
    for (const bool saved : {true, false}) {
        SCOPED_TRACE(saved ? "the broker saved it" : "the broker never saw it");
        std::atomic<int> joins{0};
        std::atomic<int> commits{0};
        const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader& r) {
            if (h.api == protocol::Api::kJoinGroup)
                return joined_frame(h.correlation_id, ++joins == 2 && saved ? 1 : 0, 0);
            if (h.api == protocol::Api::kFetch) {
                const uint64_t offset = protocol::FetchRequest::decode(r).positions.at(0).offset;
                return fetch_frame(h.correlation_id, 0, 2, encoded(offset, "m"));
            }
            return ++commits == 1 ? kHangUp : protocol::response_frame(h.correlation_id, protocol::Empty{});
        });
        Consumer consumer(fake_group(broker));
        consumer.commit(consumer.poll().at(0));
        EXPECT_EQ(commits, saved ? 1 : 2);
        EXPECT_EQ(consumer.poll().at(0).record.offset, 1u);
    }
}

TEST(ConsumerErrors, GoodMessagesBeforeADamagedOneStillArrive) {
    std::string damaged = encoded(1, "two");
    damaged[damaged.size() - 3] ^= 1;
    const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader& r) {
        if (h.api == protocol::Api::kJoinGroup) return joined_frame(h.correlation_id, 0, 0);
        const uint64_t offset = protocol::FetchRequest::decode(r).positions.at(0).offset;
        return fetch_frame(h.correlation_id, 0, 2, offset == 0 ? encoded(0, "one") + damaged : damaged);
    });
    Consumer consumer(fake_group(broker));
    EXPECT_EQ(consumer.poll().at(0).record.value, "one");
    try {
        consumer.poll();
        FAIL() << "expected an error";
    } catch (const Error& e) {
        EXPECT_EQ(e.code(), ErrorCode::kCorruptData);
        EXPECT_THAT(e.what(), testing::HasSubstr("partition 0 at offset 1"));
    }
}

TEST(ConsumerErrors, GivesUpAfterTheRejoinTimeout) {
    std::atomic<int> joins{0};
    const FakeBroker broker([&](const protocol::RequestHeader& h, ByteReader&) {
        // Lets us in every time and then breaks: must not go on for ever.
        if (h.api == protocol::Api::kJoinGroup) {
            ++joins;
            return joined_frame(h.correlation_id, 0, 0);
        }
        return kHangUp;
    });
    ConsumerOptions options = fake_group(broker);
    options.rejoin_timeout = 200ms;
    Consumer consumer(options);
    const std::atomic<bool> never{false};
    EXPECT_NE(connection_error_of([&] { consumer.run([](const Message&) {}, never); }), "<no connection error>");
    EXPECT_GT(joins, 1);
    EXPECT_LT(joins, 50);  // it pauses in between
}

TEST(ConsumerErrors, NoBrokerIsReportedAtOnce) {
    ConsumerOptions options;
    options.client.port = unused_port();
    options.group = "g";
    options.topic = "t";
    options.rejoin_timeout = 1h;
    Consumer consumer(options);
    EXPECT_THAT(connection_error_of([&] { consumer.poll(); }), testing::HasSubstr("Connection refused"));
}
