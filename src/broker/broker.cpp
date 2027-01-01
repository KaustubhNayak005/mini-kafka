#include "broker/broker.h"

#include <fcntl.h>
#include <sys/file.h>

#include <algorithm>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "broker/follower.h"
#include "broker/follower_progress.h"
#include "broker/group_coordinator.h"
#include "broker/offset_store.h"
#include "broker/topic_manager.h"
#include "common/bytes.h"
#include "common/error.h"
#include "common/file.h"
#include "protocol/messages.h"

namespace mk {
namespace {

using namespace protocol;
using Clock = std::chrono::steady_clock;

constexpr size_t kMaxHeaders = 1000;
constexpr uint32_t kLargestMessageLimit = 32 * 1024 * 1024;
constexpr uint64_t kMaxFetchPerPartition = 8 * 1024 * 1024;
constexpr uint64_t kMaxFetchTotal = 16 * 1024 * 1024;
constexpr uint32_t kMaxFetchWaitMs = 60'000;

// Two brokers writing to the same files would destroy them. The lock goes
// away by itself when the process ends, however it ends.
UniqueFd lock_data_dir(const std::filesystem::path& dir) {
    std::filesystem::create_directories(dir);
    UniqueFd fd = open_file(dir / "LOCK", O_RDWR | O_CREAT);
    while (::flock(fd.get(), LOCK_EX | LOCK_NB) != 0) {
        if (errno == EINTR) continue;
        if (errno == EWOULDBLOCK) {
            throw Error(ErrorCode::kStorage, "data folder " + dir.string() + " is in use by another broker");
        }
        throw_errno("lock " + dir.string());
    }
    return fd;
}

template <typename Request>
Request decode_body(ByteReader& r) {
    Request request = Request::decode(r);
    r.expect_end();
    return request;
}

net::Reply reply_with(std::string frame, bool close = false) {
    net::Reply reply;
    reply.chunks.push_back({std::move(frame), {}});
    reply.close = close;
    return reply;
}

template <typename Response>
net::Reply answer(uint32_t correlation_id, const Response& response) {
    return reply_with(response_frame(correlation_id, response));
}

uint64_t message_bytes(const Record& record) {
    uint64_t total = record.key.size() + record.value.size();
    for (const Header& header : record.headers) total += header.name.size() + header.value.size();
    return total;
}

// A follower asks for what comes after its last record, and has everything up
// to there. Checks that we have the same record, and counts it. True if that
// confirmed messages.
bool note_follower(const Topic& topic, const FetchRequest::Position& position, uint64_t follower) {
    const auto ours = topic.partitions[position.partition]->checksum_before(position.offset);
    if (ours && position.checksum != 0 && *ours != position.checksum) {
        throw Error(ErrorCode::kLogsDiffer, "the records before the offset are not the same");
    }
    return !topic.confirmed.empty() && topic.confirmed[position.partition]->saved_by(follower, position.offset);
}

}  // namespace

struct Broker::Impl {
    explicit Impl(BrokerOptions o)
        : options(std::move(o)),
          lock(lock_data_dir(options.data_dir)),
          topics(options.data_dir / "topics", options.log, options.wait_for_followers),
          offsets(options.data_dir / "offsets.log"),
          groups(topics, offsets) {
        if (options.max_message_bytes == 0 || options.max_message_bytes > kLargestMessageLimit) {
            throw Error(ErrorCode::kInvalidArgument, "the largest message must be between 1 byte and 32 MiB");
        }
        if (options.follow && options.wait_for_followers > 0) {
            throw Error(ErrorCode::kInvalidArgument, "a follower cannot have followers of its own");
        }
        if (offsets.truncated_bytes() > 0) {
            std::fprintf(stderr, "recovered group progress: cut off %llu bytes of an unfinished write\n",
                         static_cast<unsigned long long>(offsets.truncated_bytes()));
        }
        groups.rewind_to_log_ends();
        if (options.follow) {
            follower = std::make_unique<Follower>(*options.follow, follower_number(options.data_dir), topics);
        }
        background = std::thread([this] { run_background(); });
    }

    ~Impl() {
        follower.reset();
        {
            std::lock_guard guard(background_mutex);
            stopping = true;
        }
        background_wake.notify_all();
        background.join();
        flush_logs();
        attempt("group progress", [this] { offsets.flush(); });
    }

    net::Reply dispatch(uint64_t connection, const RequestHeader& header, ByteReader& body, bool may_wait);
    net::Reply create_topic(uint32_t id, const CreateTopicRequest& request);
    net::Reply list_topics(uint32_t id);
    net::Reply produce(uint32_t id, ProduceRequest request, bool may_wait);
    net::Reply fetch(uint64_t connection, uint32_t id, const FetchRequest& request, bool may_wait);
    void throw_if_follower(Api api) const;

    void run_background();
    void flush_logs();
    void enforce_retention();
    template <typename Action>
    void attempt(const std::string& what, Action&& action);

    const BrokerOptions options;
    const UniqueFd lock;
    TopicManager topics;
    OffsetStore offsets;
    GroupCoordinator groups;
    ConnectedFollowers followers;        // if this is a leader
    std::unique_ptr<Follower> follower;  // if this is a follower
    std::function<void()> wake = [] {};

    std::mutex background_mutex;
    std::condition_variable background_wake;
    bool stopping = false;
    std::map<std::string, std::string> reported;  // the last error printed about each thing
    std::thread background;                       // last: it uses everything above
};

Broker::Broker(BrokerOptions options) : impl_(std::make_unique<Impl>(std::move(options))) {}

Broker::~Broker() = default;

void Broker::set_wake(std::function<void()> wake) {
    impl_->wake = std::move(wake);
}

void Broker::disconnected(uint64_t connection) {
    impl_->groups.release(connection);
    impl_->followers.disconnected(connection);
}

// Runs on a worker thread, where an exception would end the whole process.
// So whatever goes wrong becomes an answer.
net::Reply Broker::handle(uint64_t connection, std::string_view frame, bool may_wait) {
    uint32_t id = 0;
    try {
        ByteReader reader(frame);
        const RequestHeader header = RequestHeader::decode(reader);
        id = header.correlation_id;
        if (header.version != kVersion) {
            const std::string text =
                "this broker speaks version " + std::to_string(kVersion) + ", not " + std::to_string(header.version);
            return reply_with(error_frame(id, ErrorCode::kUnsupportedVersion, text), true);
        }
        return impl_->dispatch(connection, header, reader, may_wait);
    } catch (const Error& e) {
        // After nonsense we cannot trust anything else on this connection.
        return reply_with(error_frame(id, e.code(), e.what()), e.code() == ErrorCode::kMalformedRequest);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "internal error: %s\n", e.what());
        return reply_with(error_frame(id, ErrorCode::kInternal, e.what()));
    }
}

// A follower is a copy and not a second place to work with: what it has may be
// old, and what clients wrote to it would make it differ from the leader.
void Broker::Impl::throw_if_follower(Api api) const {
    if (!options.follow) return;
    switch (api) {
        case Api::kCreateTopic:
        case Api::kProduce:
        case Api::kFetch:
        case Api::kJoinGroup:
        case Api::kCommit:
        case Api::kNack:
        case Api::kDescribeGroup:
            throw Error(ErrorCode::kNotLeader, "this broker only keeps a copy; its leader is " + options.follow->host +
                                                   ":" + std::to_string(options.follow->port));
        case Api::kPing:
        case Api::kListTopics:
        case Api::kDescribeTopic:
        case Api::kListOffsets: return;
    }
}

net::Reply Broker::Impl::dispatch(uint64_t connection, const RequestHeader& header, ByteReader& body, bool may_wait) {
    const uint32_t id = header.correlation_id;
    throw_if_follower(header.api);
    switch (header.api) {
        case Api::kPing: decode_body<PingRequest>(body); return answer(id, Empty{});
        case Api::kCreateTopic: return create_topic(id, decode_body<CreateTopicRequest>(body));
        case Api::kListTopics: {
            const auto request = decode_body<ListTopicsRequest>(body);
            if (request.follower != 0) followers.seen(connection, request.follower);
            return list_topics(id);
        }
        case Api::kDescribeTopic: {
            const auto topic = topics.get(decode_body<DescribeTopicRequest>(body).topic);
            return answer(id, TopicInfo{topic->name, topic->config});
        }
        case Api::kProduce: return produce(id, decode_body<ProduceRequest>(body), may_wait);
        case Api::kFetch: return fetch(connection, id, decode_body<FetchRequest>(body), may_wait);
        case Api::kListOffsets: {
            const auto request = decode_body<ListOffsetsRequest>(body);
            const auto topic = topics.get(request.topic);
            const Log& log = topic->partition(request.partition);
            return answer(id, ListOffsetsResponse{log.start_offset(), topic->readable_end(request.partition)});
        }
        case Api::kJoinGroup: return answer(id, groups.join(connection, decode_body<JoinGroupRequest>(body)));
        case Api::kCommit: groups.commit(connection, decode_body<CommitRequest>(body)); return answer(id, Empty{});
        case Api::kNack: {
            const NackResponse response = groups.nack(connection, decode_body<NackRequest>(body));
            if (response.dead_lettered) wake();  // someone may be waiting on the dead-letter topic
            return answer(id, response);
        }
        case Api::kDescribeGroup: return answer(id, groups.describe(decode_body<DescribeGroupRequest>(body)));
    }
    throw Error(ErrorCode::kUnknownApi, "unknown request type " + std::to_string(static_cast<int>(header.api)));
}

net::Reply Broker::Impl::create_topic(uint32_t id, const CreateTopicRequest& request) {
    topics.create(request.name, request.config);
    return answer(id, Empty{});
}

net::Reply Broker::Impl::list_topics(uint32_t id) {
    TopicList list;
    for (const auto& topic : topics.all()) list.topics.push_back({topic->name, topic->config});
    return answer(id, list);
}

net::Reply Broker::Impl::produce(uint32_t id, ProduceRequest request, bool may_wait) {
    const auto topic = topics.get(request.topic);
    Log& log = topic->partition(request.partition);
    if (request.records.empty()) throw Error(ErrorCode::kInvalidArgument, "there are no messages in the request");
    for (const Record& record : request.records) {
        if (record.headers.size() > kMaxHeaders) {
            throw Error(ErrorCode::kInvalidArgument, "a message can have at most 1000 headers");
        }
        if (const uint64_t size = message_bytes(record); size > options.max_message_bytes) {
            throw Error(ErrorCode::kMessageTooLarge, "a message of " + std::to_string(size) +
                                                         " bytes is over the limit of " +
                                                         std::to_string(options.max_message_bytes));
        }
    }
    if (const uint32_t needed = options.wait_for_followers; needed > 0) {
        if (const size_t connected = followers.count(); connected < needed) {
            throw Error(ErrorCode::kTooFewFollowers, "nothing was saved: " + std::to_string(needed) +
                                                         " follower(s) must have each message, but " +
                                                         std::to_string(connected) + " are connected");
        }
    }
    const uint64_t base = log.append(request.records);
    wake();

    // Without followers to wait for, this is true already.
    const auto confirmed = [topic, partition = request.partition, end = base + request.records.size()] {
        return topic->readable_end(partition) >= end;
    };
    const auto finish = [id, base, confirmed] {
        if (confirmed()) return answer(id, ProduceResponse{base});
        return reply_with(error_frame(id, ErrorCode::kNotConfirmed,
                                      "saved at offset " + std::to_string(base) +
                                          ", but too few followers have it yet; sending it again can make a copy"));
    };
    if (confirmed() || !may_wait) return finish();
    // Not in this thread: the followers' requests need it.
    net::Reply reply;
    reply.wait = net::Reply::Wait{confirmed, options.follower_timeout, finish};
    return reply;
}

net::Reply Broker::Impl::fetch(uint64_t connection, uint32_t id, const FetchRequest& request, bool may_wait) {
    if (request.positions.empty() || request.positions.size() > kMaxPartitions) {
        throw Error(ErrorCode::kInvalidArgument, "a fetch must name between 1 and 1024 partitions");
    }
    const auto topic = topics.get(request.topic);
    for (const auto& position : request.positions) topic->partition(position.partition);  // all must exist
    const bool from_follower = request.follower != 0;
    if (from_follower) followers.seen(connection, request.follower);

    struct Part {
        FetchedPartition info;
        FileSlice data;
    };
    std::vector<Part> parts;
    const uint64_t per_partition = std::min<uint64_t>(request.max_bytes, kMaxFetchPerPartition);
    uint64_t budget = kMaxFetchTotal;
    bool nothing_to_say = true;
    bool confirmed_more = false;
    for (const auto& position : request.positions) {
        const Log& log = topic->partition(position.partition);
        Part part;
        part.info.partition = position.partition;
        try {
            // A follower must get what is not confirmed yet, or it never would be.
            if (from_follower && note_follower(*topic, position, request.follower)) confirmed_more = true;
            const uint64_t limit = from_follower ? Log::kNoLimit : topic->readable_end(position.partition);
            if (budget > 0) {
                Log::ReadResult result = log.read(position.offset, std::min(per_partition, budget), limit);
                part.info.start_offset = result.start_offset;
                part.info.end_offset = std::min(result.end_offset, limit);
                part.data = std::move(result.data);
                budget -= std::min(budget, part.data.length);
            } else {
                part.info.start_offset = log.start_offset();
                part.info.end_offset = std::min(log.end_offset(), limit);
            }
        } catch (const Error& e) {
            // One partition's trouble must not hold up the others.
            part.info.error = e.code();
            part.info.start_offset = log.start_offset();
            part.info.end_offset = log.end_offset();
        }
        if (part.data.length > 0 || part.info.error != ErrorCode::kNone) nothing_to_say = false;
        parts.push_back(std::move(part));
    }
    if (confirmed_more) wake();  // for the producers and consumers that wait for it

    net::Reply reply;
    if (nothing_to_say && may_wait && request.max_wait_ms > 0) {
        const auto ready = [topic, from_follower, positions = request.positions] {
            return std::any_of(positions.begin(), positions.end(), [&](const auto& position) {
                const uint32_t p = position.partition;
                return (from_follower ? topic->partitions[p]->end_offset() : topic->readable_end(p)) > position.offset;
            });
        };
        const std::chrono::milliseconds limit(std::min(request.max_wait_ms, kMaxFetchWaitMs));
        reply.wait = net::Reply::Wait{ready, limit};
        return reply;
    }

    // The records themselves never pass through here: each chunk is a little
    // text followed by a piece of a log file for sendfile().
    ByteWriter w;
    w.num<uint32_t>(0);  // the size of the frame, filled in below
    ResponseHeader{id, ErrorCode::kNone}.encode(w);
    w.num(static_cast<uint32_t>(parts.size()));
    uint64_t total = 0;
    for (Part& part : parts) {
        part.info.encode_without_records(w, static_cast<uint32_t>(part.data.length));
        if (part.data.length == 0) continue;
        total += w.size() + part.data.length;
        reply.chunks.push_back({w.take(), std::move(part.data)});
        w = ByteWriter();
    }
    if (w.size() > 0) {
        total += w.size();
        reply.chunks.push_back({w.take(), {}});
    }
    store_le(reply.chunks.front().bytes.data(), static_cast<uint32_t>(total - sizeof(uint32_t)));
    return reply;
}

// Runs something that must not stop the broker when it fails. The same error
// about the same thing is printed once, not on every round.
template <typename Action>
void Broker::Impl::attempt(const std::string& what, Action&& action) {
    try {
        action();
        reported.erase(what);
    } catch (const std::exception& e) {
        std::string& last = reported[what];
        if (last == e.what()) return;
        last = e.what();
        std::fprintf(stderr, "%s: %s\n", what.c_str(), e.what());
    }
}

void Broker::Impl::flush_logs() {
    for (const auto& topic : topics.all()) {
        for (size_t p = 0; p < topic->partitions.size(); ++p) {
            attempt("flush " + topic->name + "/" + std::to_string(p), [&] { topic->partitions[p]->flush(); });
        }
    }
}

void Broker::Impl::enforce_retention() {
    for (const auto& topic : topics.all()) {
        for (size_t p = 0; p < topic->partitions.size(); ++p) {
            const std::string name = topic->name + "/" + std::to_string(p);
            attempt("clean up " + name, [&] {
                const uint64_t confirmed = topic->readable_end(static_cast<uint32_t>(p));
                const size_t deleted = topic->partitions[p]->enforce_retention(now_ms(), confirmed);
                if (deleted > 0) std::fprintf(stderr, "deleted %zu old segment(s) of %s\n", deleted, name.c_str());
            });
        }
    }
}

void Broker::Impl::run_background() {
    Clock::time_point next_flush = Clock::now() + options.fsync_interval;
    Clock::time_point next_retention = Clock::now();
    std::unique_lock guard(background_mutex);
    while (!stopping) {
        guard.unlock();
        if (Clock::now() >= next_retention) {
            enforce_retention();
            next_retention = Clock::now() + options.retention_interval;
        }
        if (Clock::now() >= next_flush) {
            if (options.log.fsync == FsyncMode::kInterval) flush_logs();
            attempt("group progress", [this] { offsets.flush(); });
            next_flush = Clock::now() + options.fsync_interval;
        }
        guard.lock();
        background_wake.wait_until(guard, std::min(next_flush, next_retention), [this] { return stopping; });
    }
}

}  // namespace mk
