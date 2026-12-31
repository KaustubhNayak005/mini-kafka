#include "client/producer.h"

#include <algorithm>
#include <deque>
#include <exception>
#include <thread>
#include <vector>

#include "client/connection.h"
#include "common/crc32c.h"

namespace mk::client {

struct Producer::Impl {
    struct Batch {
        protocol::ProduceRequest request;
        size_t bytes = 0;
    };

    Impl(std::string topic_name, ProducerOptions producer_options)
        : topic(std::move(topic_name)), options(std::move(producer_options)), connection(options.client) {}

    bool full(const Batch& batch) const {
        return batch.request.records.size() >= options.batch_records || batch.bytes >= options.batch_bytes;
    }

    // Only a broken connection is worth another try. A refusal by the broker
    // would be the same the second time.
    template <typename F>
    auto with_retries(F&& action) {
        auto pause = options.retry_backoff;
        for (int attempt = 0;; ++attempt) {
            try {
                return action();
            } catch (const ConnectionError&) {
                if (attempt >= options.retries) throw;
            }
            std::this_thread::sleep_for(pause);
            pause = std::min<std::chrono::milliseconds>(pause * 2, std::chrono::seconds(10));
        }
    }

    uint32_t choose_partition(const Record& record) {
        const auto count = static_cast<uint32_t>(partitions.size());
        return record.key.empty() ? next_partition++ % count : crc32c(record.key) % count;
    }

    // Moves new records into their partition's batches. A record is always
    // stored somewhere before anything that can fail, so an exception from
    // send() never means that its record was dropped.
    void sort_into_batches() {
        if (partitions.empty()) {
            const protocol::DescribeTopicRequest request{topic};
            const uint32_t count = with_retries([&] { return connection.call(request); }).config.partitions;
            if (count == 0) throw ConnectionError("the broker says the topic has no partitions");
            partitions.resize(count);
        }
        for (Record& record : unsorted) {
            const uint32_t partition = choose_partition(record);
            std::deque<Batch>& batches = partitions[partition];
            if (batches.empty() || full(batches.back())) {
                batches.emplace_back();
                batches.back().request.topic = topic;
                batches.back().request.partition = partition;
            }
            Batch& batch = batches.back();
            batch.bytes += kRecordPrefix + kMinRecordBody + record.key.size() + record.value.size();
            for (const Header& header : record.headers) batch.bytes += header.name.size() + header.value.size() + 6;
            batch.request.records.push_back(std::move(record));
            if (full(batch)) to_send.push_back(partition);
        }
        unsorted.clear();
    }

    void send_first(std::deque<Batch>& batches) {
        with_retries([&] { return connection.call(batches.front().request); });
        confirmed += batches.front().request.records.size();
        batches.pop_front();
    }

    void send_full_batches() {
        while (!to_send.empty()) {
            std::deque<Batch>& batches = partitions[to_send.front()];
            // flush() may have sent it already.
            if (!batches.empty() && full(batches.front())) send_first(batches);
            to_send.pop_front();
        }
    }

    void send_everything() {
        std::exception_ptr refusal;
        for (std::deque<Batch>& batches : partitions) {
            try {
                while (!batches.empty()) send_first(batches);
            } catch (const Error&) {
                // One partition's trouble must not hold up the others.
                if (!refusal) refusal = std::current_exception();
            }
        }
        if (refusal) std::rethrow_exception(refusal);
        to_send.clear();
    }

    const std::string topic;
    const ProducerOptions options;
    Connection connection;
    std::vector<Record> unsorted;               // waiting until we know how many partitions there are
    std::vector<std::deque<Batch>> partitions;  // unsent batches, oldest first
    std::deque<uint32_t> to_send;               // partitions with a full batch, one entry for each
    uint32_t next_partition = 0;
    uint64_t confirmed = 0;
};

Producer::Producer(std::string topic, ProducerOptions options)
    : impl_(std::make_unique<Impl>(std::move(topic), std::move(options))) {}
Producer::~Producer() = default;
Producer::Producer(Producer&&) noexcept = default;
Producer& Producer::operator=(Producer&&) noexcept = default;

void Producer::send(std::string value, std::string key) {
    Record record;
    record.key = std::move(key);
    record.value = std::move(value);
    send(std::move(record));
}

void Producer::send(Record record) {
    impl_->unsorted.push_back(std::move(record));
    impl_->sort_into_batches();
    impl_->send_full_batches();
}

void Producer::flush() {
    if (impl_->unsorted.empty() && impl_->partitions.empty()) return;
    impl_->sort_into_batches();
    impl_->send_everything();
}

uint64_t Producer::confirmed() const {
    return impl_->confirmed;
}

}  // namespace mk::client
