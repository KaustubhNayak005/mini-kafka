# mini-kafka

[![CI](https://github.com/KaustubhNayak005/mini-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/KaustubhNayak005/mini-kafka/actions/workflows/ci.yml)

A small message broker, written from scratch in C++20 for Linux. Programs send it messages, it writes them to an append-only log on disk, and other programs read them later, at their own pace, and continue where they stopped. A second server can keep a copy of everything.

It has no dependencies apart from Linux and the C++ standard library (GoogleTest is only used for the tests).

- **Crash-safe, and tested that way.** One test kills the real server with `kill -9` at random moments, restarts it and checks every message that was confirmed: 450 kills, 142,583 confirmed messages, none lost. Another one simulates power failures and starts the log on every disk they could leave behind: 509,994 disks, nothing lost that was promised.
- **Retries and a dead-letter topic.** A message that a consumer cannot handle is tried again after 1, 2, 4... seconds, and finally moved to `<topic>.dlq` with the reason attached. The rest of the queue is not blocked for ever, and nothing disappears.
- **Replication, with fixed roles.** A follower copies the leader's logs with the same offsets. With `--wait-for-followers 1`, a message is confirmed only when both servers have it. In the test, both are killed at random moments and the leader's disk is deleted again and again: 1,620 kills, 285 lost disks, 92,464 confirmed messages, none lost. There is no automatic failover: a person has to switch over.
- **Fast where it matters, and measured.** One `epoll` thread for all connections, group commit so that producers share each `fsync`, `sendfile` so that messages go from the file to the network without being copied through the broker. [docs/EVALUATION.md](docs/EVALUATION.md) compares each of these decisions with the simpler alternative.

New to all this? [docs/LEARN.md](docs/LEARN.md) explains every idea from zero, with experiments to try. [docs/HLD-LLD.md](docs/HLD-LLD.md) shows the high-level and low-level design in pictures, with questions to check yourself.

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

## How it works

```mermaid
flowchart LR
    P[Producers] -->|TCP| N
    C[Consumers] -->|TCP| N
    subgraph Broker
        N[Network thread<br/>epoll] --> W[Worker threads]
        W --> T[Topics and partitions]
        W --> G[Consumer groups<br/>retries, dead letters]
    end
    T --> L[(Log segments<br/>+ sparse index)]
    G --> O[(Committed offsets)]
    F[Follower<br/>a second broker] -->|TCP, copies the logs| N
```

Every partition is a folder of segment files. A record is a length, a CRC32C checksum and the message, and looks the same on disk and on the network. After a crash, the broker checks the last segment record by record and cuts it off at the first incomplete one.

| Folder | |
|---|---|
| [`src/storage`](src/storage) | the log: records, segments, index, recovery, retention |
| [`src/network`](src/network) | epoll loop, worker threads, `sendfile`, long polling |
| [`src/protocol`](src/protocol) | the binary protocol |
| [`src/broker`](src/broker) | topics, consumer groups, retries, dead letters, followers |
| [`client`](client), [`cli`](cli), [`bench`](bench) | client library, command-line tool, benchmark and experiments |
| [`tests`](tests), [`fuzz`](fuzz) | tests and fuzzers |

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) explains the design and the reasons for it, [docs/REPLICATION.md](docs/REPLICATION.md) everything about followers, and [docs/PROTOCOL.md](docs/PROTOCOL.md) every byte.

## Keep a copy on a second server

```bash
build/release/minikafka-server --data-dir a --port 9092 --wait-for-followers 1    # the leader
build/release/minikafka-server --data-dir b --port 9093 --follow 127.0.0.1:9092   # a follower
```

Clients only talk to the leader. If it is lost, make sure that it stays off, and start the follower's folder without `--follow`. [docs/REPLICATION.md](docs/REPLICATION.md) says what happens when a follower restarts, falls too far behind, or has something else than its leader.

Waiting for a follower costs about half the speed with `--fsync always`, because each message then waits for two disks, one after the other:

![A request takes about twice as long when it waits for a follower](docs/results/followers.svg)

## Numbers

Measured with `minikafka-bench`: 4 producers, 4 consumers and 4 partitions, messages of 100 bytes in batches of 500. Everything runs on one laptop (Intel i5-12500H, plugged in, Samsung NVMe SSD, Ubuntu 24.04 in WSL2). Each number is the median of three runs, with 5 million messages for `always` and 20 million for the others.

| `--fsync` | Produce | Consume | Latency p50 | Latency p99 |
|---|---|---|---|---|
| `always` (default) | 583,000 msg/s, 58 MB/s | 13.0 million msg/s, 1.3 GB/s | 2.0 ms | 21 ms |
| `interval` | 3.1 million msg/s, 309 MB/s | 12.3 million msg/s, 1.2 GB/s | 0.5 ms | 1.4 ms |
| `never` | 2.3 million msg/s, 229 MB/s | 13.0 million msg/s, 1.3 GB/s | 0.4 ms | 1.0 ms |

Latency is the time from the producer to the consumer, for single messages at 200 per second. Half of the messages were at least as fast as p50, and 99% at least as fast as p99. How to read this:

- **Safety costs speed.** With `always`, a batch is confirmed only when the disk has it, which takes about 3 ms here. Larger batches help the most: with 5,000 messages per batch, a run reached 1.8 million msg/s.
- **The slowest messages depend on the disk.** With `always`, most take about 2 ms, but one in a hundred takes 21 ms or longer.
- **Without fsync, there are pauses.** When Linux falls behind with writing, it makes writers wait. In five of the six runs the slowest batch took 0.3 to 0.8 seconds. In one run with `never` it took 9.5 seconds, and that run reached only 0.8 million msg/s.
- **Consuming is fast because the messages are still in memory**, and `sendfile` passes them on without a copy. Old messages come from the disk and are slower.

To measure your own machine, start a broker and run `build/release/minikafka-bench`.

[docs/EVALUATION.md](docs/EVALUATION.md) looks at single decisions. For example, 64 threads writing to one log with `always`:

![Shared flushes bring about 12,000 appends per second instead of about 500](docs/results/group-commit.svg)

## What it promises, and what it does not

**At-least-once delivery.** A confirmed message reaches every consumer group, but it can arrive twice: when a producer has to repeat a request because the answer got lost, or when a consumer dies before it commits. Consumers should cope with repeats.

| `--fsync` | A message is confirmed when... | Broker killed | Power failure |
|---|---|---|---|
| `always` (default) | it is on the disk | nothing lost | nothing lost, if the disk is honest |
| `interval` | Linux has it; a flush follows within 200 ms | nothing lost | the last moments can be lost |
| `never` | Linux has it | nothing lost | whatever Linux had not written can be lost |

The crash tests with `kill -9` check the "broker killed" column. The "power failure" column is checked with a simulated disk. No real plug was pulled, so it still rests on `fdatasync` and the disk keeping their word.

All of this is about one server. Against the loss of a whole disk there is only a copy: with `--wait-for-followers 1`, every confirmed message is on a second server too.

Left out on purpose: automatic failover (choosing a new leader without a person), automatic rebalancing of consumer groups, exactly-once delivery, passwords and encryption. The broker only listens on `127.0.0.1` unless told otherwise; do not open it to a network you do not trust. It does not speak Kafka's own protocol.

## Tests

261 tests, all of them also run with AddressSanitizer, UndefinedBehaviorSanitizer and ThreadSanitizer:

- every layer on its own, and everything together over real connections
- the log cut off at every possible byte, and with every single byte damaged
- random bytes sent to the decoders, and two fuzzers that search for inputs that break them or the recovery
- the real server killed at random moments, also in the middle of retries
- a leader and a follower, both killed at random moments, and the leader's disk deleted for good
- a disk that fails, fills up or loses power at the worst moment
- clients that are slow, greedy, silent or gone

```bash
ctest --test-dir build/release --output-on-failure
MK_CRASH_ROUNDS=500 build/release/tests/crash_test         # kill it more often
MK_CRASH_ROUNDS=120 build/release/tests/replication_crash_test
MK_POWER_RUNS=60 build/release/tests/power_failure_test     # try more broken disks
```

GitHub Actions runs them with GCC, Clang, AddressSanitizer + UndefinedBehaviorSanitizer and ThreadSanitizer, runs the demo and the fuzzers, and builds and tries the Docker image. The tests reach about 94% of the lines in `src` and `client`. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
