# mini-kafka

[![CI](https://github.com/KaustubhNayak005/mini-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/KaustubhNayak005/mini-kafka/actions/workflows/ci.yml)

A message broker for one machine, written from scratch in C++20 for Linux. Programs send it messages, it writes them to an append-only log on disk, and other programs read them later, at their own pace, and continue where they stopped.

It has no dependencies apart from Linux and the C++ standard library (GoogleTest is only used for the tests).

- **Crash-safe, and tested that way.** One test kills the real server with `kill -9` at random moments, restarts it and checks every message that was confirmed: 450 kills, 262,558 confirmed messages, none lost. Another one simulates power failures and starts the log on every disk they could leave behind: 388,056 disks, nothing lost that was promised.
- **Retries and a dead-letter topic.** A message that a consumer cannot handle is tried again after 1, 2, 4... seconds, and finally moved to `<topic>.dlq` with the reason attached. The rest of the queue is not blocked for ever, and nothing disappears.
- **Fast where it matters.** One `epoll` thread for all connections, group commit so that producers share each `fsync`, `sendfile` so that messages go from the file to the network without being copied through the broker.

New to all this? [docs/LEARN.md](docs/LEARN.md) explains every idea from zero, with experiments to try.

## Try it

You need Linux or WSL2, CMake 3.22+, Ninja and GCC or Clang with C++20.

```bash
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/release
scripts/demo.sh build/release        # shows everything below, and checks it
```

By hand, with the broker in one terminal:

```bash
build/release/minikafka-server --data-dir /tmp/mini-kafka
```

and the command-line tool in another:

```bash
cd build/release
./minikafka topic create orders --partitions 3 --max-attempts 3
printf 'alice:2 pizzas\nbob:1 salad\nalice:poison soup\n' | ./minikafka produce orders --key-separator :
./minikafka consume orders --group kitchen --fail-if-contains poison --exit-when-idle 6000
./minikafka consume orders.dlq --from-beginning --exit-when-idle 500 --details
./minikafka group describe kitchen orders
```

Or with Docker:

```bash
docker build -t mini-kafka .
docker run --rm -p 127.0.0.1:9092:9092 -v mini-kafka-data:/data mini-kafka
```

## Use it from C++

```cpp
#include "client/consumer.h"
#include "client/producer.h"

mk::client::Producer producer("orders");
producer.send("2 pizzas", "alice");  // same key, same partition, so in order
producer.flush();                    // returns once the broker has saved it

mk::client::ConsumerOptions options;
options.group = "kitchen";
options.topic = "orders";
mk::client::Consumer consumer(options);

std::atomic<bool> stop{false};
consumer.run([](const mk::client::Message& message) {
    cook(message.record.value);      // throw, and the message is tried again later
}, stop);
```

## License

[MIT](LICENSE)
