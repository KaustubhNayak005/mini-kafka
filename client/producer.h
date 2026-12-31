#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "client/client.h"

namespace mk::client {

struct ProducerOptions {
    ClientOptions client;
    size_t batch_records = 500;                    // send a partition's batch at this many records...
    size_t batch_bytes = 256 * 1024;               // ...or this many bytes, whichever comes first
    int retries = 5;                               // after a ConnectionError
    std::chrono::milliseconds retry_backoff{100};  // doubles each time
};

// Sends messages to one topic in batches. Messages with the same key always go
// to the same partition and so keep their order; messages without a key are
// spread evenly.
//
// Delivery is at-least-once: if the connection breaks after the broker saved a
// batch but before it answered, the retry saves that batch a second time.
class Producer {
public:
    explicit Producer(std::string topic, ProducerOptions options = {});
    ~Producer();  // does not send what is left: call flush() first
    Producer(Producer&&) noexcept;
    Producer& operator=(Producer&&) noexcept;

    // Sends a batch when one is full. If that throws, nothing is lost: the
    // message is kept with the others that are not confirmed yet. Do not send it
    // again; the next send() or flush() continues with it.
    void send(std::string value, std::string key = "");
    void send(Record record);

    // Returns once the broker has confirmed everything sent so far.
    void flush();

    uint64_t confirmed() const;  // messages the broker has saved

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mk::client
