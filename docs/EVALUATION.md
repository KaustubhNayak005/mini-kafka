# Evaluation: what do the design decisions bring?

Every design decision makes the code more complicated. This document asks whether that is worth it. Each experiment changes **one** thing, keeps the rest the same, and compares.

| | Question | Answer |
|---|---|---|
| 1 | Do writers that arrive together share a flush? | Now they do: 64 writers reach 12,300 appends per second instead of 545. The first version did not, and this experiment found the mistake. |
| 2 | What does `sendfile()` save? | 3.6 times the throughput for fetches of 4 MB, nothing for fetches up to 16 KB. |
| 3 | What do batches bring? | With `--fsync always`, 1,000 messages per request are about 970 times as fast as one. |
| 4 | How many index entries are enough? | One per 4 KB. More do not help, fewer make searching slower. |
| 5 | Do segments keep restarts short? | Yes: 0.06 instead of 0.82 seconds for 1 GB. |
| 6 | What does it cost to wait for a follower? | About half the speed with `--fsync always`: two flushes, one after the other. The first version lost up to three quarters, and this experiment led to the reason. |
| 7 | Is a confirmed message ever lost? | Not in 450 kills of one broker, 1,620 kills of a leader and its follower, and 509,994 simulated power failures. |

## How it was measured

- **Machine:** one laptop, plugged in. Intel i5-12500H (16 logical CPUs), Samsung NVMe SSD, Ubuntu 24.04 in WSL2 on Windows 11, GCC 13.3, release build.
- **Program:** [bench/experiments.cpp](../bench/experiments.cpp). Experiments 1, 4 and 5 use the storage code directly. Experiments 2, 3 and 6 start real brokers in processes of their own and talk to them over TCP.
- **Repeats:** three runs of one second for each point (half a second in experiment 4, one start per run in experiment 5). The text and the lines in the charts use the **median**. The pale bands go from the slowest to the fastest run.
- **Data:** messages of 100 bytes, in experiment 2 of 1,000 bytes. All results are in [docs/results](results) as CSV files. [scripts/charts.py](../scripts/charts.py) draws the charts from them.

Repeat it on your machine (the folder must be on a real disk, or a flush costs nothing):

```bash
build/release/minikafka-experiments group-commit ~ > docs/results/group-commit.csv
python3 scripts/charts.py
```

## 1. Group commit

With `--fsync always`, a message is confirmed only after the disk has it. One flush takes about 2 ms here, so one writer after the other cannot do more than about 500 per second. Group commit lets one flush serve everybody who is waiting.

**Compared:** writers that share flushes, and a log where a lock forces every append to flush for itself. All of them write to the same partition.

![Appends per second and waiting time for 1 to 64 writers](results/group-commit.svg)

| 64 writers | Appends per second | Records per flush | p50 | p99 |
|---|---|---|---|---|
| One flush each | 545 | 1.0 | 1.7 ms | 1,104 ms |
| First version | 786 | 1.6 | 2.1 ms | 679 ms |
| Now | 12,272 | 31.5 | 4.9 ms | 11 ms |

**What went wrong first.** The first version passed all its tests, and it did share some flushes. But with 64 writers, only 1.6 records shared one. The reason: everybody had to get the same mutex, even writers whose data was already safe. They queued for it one after the other, and new writers overtook them. Now they sleep on a condition variable, and one signal wakes all of them ([`Log::sync_through`](../src/storage/log.cpp)). The test `WritersShareFlushes` fails with the old code.

**About 32 records per flush and not 64,** because while one group is being flushed, the other half of the writers collects for the next one.

**The price:** the typical writer waits longer, 4.9 instead of 2.1 ms. Most writers arrive while a flush is running. They have to wait for its end and then for the next one.

**Is the comparison fair?** The two versions were measured one after the other. The control, one flush each, gave 440 to 492 appends per second the first time and 410 to 559 the second time. So the machine was about equally fast.

**In the whole broker** the gain is smaller. At most one request per worker thread can wait for a flush, so there are at most 16 writers here. In a run with single messages and one partition, 16 producers together were 6 times as fast as one (3,270 and 548 messages per second).

## 2. Zero copy

**Compared:** `sendfile()`, and a replacement that reads the file into a buffer of 64 KB and then sends the buffer. Two consumers fetch data that is in memory already.

![Throughput and CPU time for fetches of 4 KB to 4 MB](results/zero-copy.svg)

| Size of a fetch | Read and send | `sendfile()` | CPU time per GB |
|---|---|---|---|
| 4 KB | 0.11 GB/s | 0.10 GB/s | 11.0 s and 11.9 s |
| 64 KB | 1.3 GB/s | 1.6 GB/s | 0.93 s and 0.77 s |
| 1 MB | 2.5 GB/s | 7.8 GB/s | 0.44 s and 0.15 s |
| 4 MB | 2.6 GB/s | 9.5 GB/s | 0.41 s and 0.12 s |

**Zero copy only pays off for large fetches.** For small ones, nearly all the time goes into handling the request itself: the system calls, the threads and the protocol. Copying 4 KB does not matter next to that.

## 3. Batches

**Compared:** 1 to 10,000 messages in one request, with and without waiting for the disk. Four producers write to four partitions.

![Messages per second for batches of 1 to 10,000](results/batches.svg)

| Messages per request | `--fsync always` | `--fsync never` |
|---|---|---|
| 1 | 1,217 | 29,053 |
| 100 | 109,556 | 1,840,063 |
| 1,000 | 1,180,164 | 3,824,054 |
| 10,000 | 1,993,078 | 2,465,991 |

- **Batches help even without a disk.** Then they save requests, not flushes.
- **They make safety cheap.** With single messages, waiting for the disk makes producers 24 times slower. With 1,000 messages per request, it is about 3 times.
- **The last point of `never` is uncertain.** It was between 1.6 and 3.1 million. At that speed, Linux sometimes stops writers because the disk cannot keep up.

## 4. Sparse index

**Compared:** one index entry per 256 bytes up to one per MB, in one segment of 64 MB. Random messages are looked up, with all data in memory.

![Search time and index size](results/sparse-index.svg)

Up to one entry per 4 KB, a search takes about 1.2 µs. Beyond that, walking from the entry to the message takes most of the time: 6 µs at 64 KB, 89 µs at 1 MB. The index at 4 KB is small, 1.9 MB per GB of messages, and always stays in memory. So **4 KB**, the value that was chosen before measuring, is a good one.

## 5. Restart after a crash

**Compared:** one large file, and segments of 64 MB. Before each start, the files are removed from memory, so they are read from the disk. The last segment is nearly full, which is the worst case for segments.

![Seconds to open logs of 64 MB to 1 GB](results/recovery.svg)

With one file, the time grows with the log, because everything has to be checked: 0.82 s for 1 GB. With segments, only the last one is checked: 0.05 to 0.06 s for every size. This is the time for one partition. The broker opens its partitions one after the other.

## 6. Waiting for a follower

**Compared:** a broker alone, a leader with a follower that nobody waits for, and leaders that wait for one or two followers. Four producers write to four partitions. Each of them sends one request and waits for the answer before it sends the next one. All brokers are processes on the same laptop and use the same disk.

![Time until a request is confirmed, with no follower, one and two](results/followers.svg)

| Messages per second | `always`, 1 per request | `always`, 1,000 per request | `never`, 1 per request | `never`, 1,000 per request |
|---|---|---|---|---|
| No follower | 1,002 | 890,000 | 29,800 | 4.5 million |
| One follower, not waiting for it | 859 | 786,000 | 16,700 | 3.5 million |
| Waiting for 1 | 527 | 445,000 | 10,700 | 2.4 million |
| Waiting for 2 | 436 | 474,000 | 6,700 | 1.6 million |

- **With `--fsync always`, waiting for one follower costs about half the speed.** The reason is simple: the leader flushes first, and only then may the follower copy, so each request waits for two flushes, one after the other. A single request takes 6.9 instead of 3.7 ms.
- **A second follower adds much less than the first,** because both followers flush at the same time. (With 1,000 messages per request it even looks faster. That is chance: the runs overlap.)
- **Without waiting for the disk, waiting for the follower is the larger part:** 0.36 instead of 0.11 ms for a single message. Two more trips between the processes take longer than the write itself, and all brokers share one processor. Even a follower that nobody waits for costs speed here. With a machine of its own it would not take the processor away from the leader.
- **Waiting for a follower instead of the disk?** One follower with `never` is about 10 times as fast as no follower with `always` (10,700 and 1,002 messages per second). But the promise is a different one: it survives the loss of one server, not a power failure that hits both.

**What went wrong first.** In the first version of the follower, one thread copied a whole topic. The same test then brought only 380 messages per second instead of 527, and with 1,000 messages per request 221,000 instead of 445,000. I had expected two flushes to cost half the speed, not up to three quarters. So every flush on both servers was timed, with one producer and one partition: 2.4 ms on the leader, then 2.4 ms on the follower, and about 0.4 ms in between. That was the expected half. The rest came from having four partitions. The leader flushes them at the same time, but the follower's only thread flushed them one after the other. Now up to four threads share a topic.

**The price:** with `never` and single messages the new version is slower, 10,700 instead of 12,800 per second. Four threads send four small requests where one thread sent one.

The two versions were measured in turns, so that a slow moment of the disk would hit both. The numbers of the first one are in [followers-first-version.csv](results/followers-first-version.csv).

## 7. Does anything get lost?

Three tests try to lose messages. They were run for longer than usual with this version.

**The broker is killed** with `kill -9` at a random moment while producers are sending. Then it is started again, and every confirmed message must be there, unchanged and in order.

| `--fsync` | Kills | Confirmed messages | Lost |
|---|---|---|---|
| `always` | 150 | 19,393 | 0 |
| `interval` | 150 | 62,929 | 0 |
| `never` | 150 | 60,261 | 0 |

This cannot show what a power failure does, because Linux survives the kill and still saves everything.

**The power fails.** For this, a test plays the disk. It records every change that the log makes to its files and "pulls the plug" after each one. Everything that was flushed is on the disk then. Of the rest, nothing, everything or a random part has arrived. The log is started on each of these disks. With `always`, every message that was readable before must still be there. With `never`, the newest may be missing, but never one in the middle.

**Result:** 509,994 disks in nine scenarios, some of them with a kill or with deleted segments before, and some on a follower that saves copies or starts over. The log started on all of them and kept what it had promised.

**The limits:** the simulation assumes that flushed data stays. What was not flushed arrives in blocks of 64 bytes (smaller than on a real disk, because the test files are small too), in any order. It covers the log of one partition, not the whole broker.

**A leader and a follower are killed,** with `--wait-for-followers 1`. One or both get a `kill -9` at a random moment and are started again. In about one round of four, the leader's folder is deleted for good, the follower takes over, and an empty new follower copies everything. In the end, every confirmed message and every message that a consumer has seen must be at its offset.

| `--fsync` | Kills | Leader's disk lost | Confirmed messages | Messages seen by the consumer | Lost |
|---|---|---|---|---|---|
| `always` | 540 | 95 | 14,555 | 18,847 | 0 |
| `interval` | 540 | 95 | 37,833 | 40,555 | 0 |
| `never` | 540 | 95 | 40,076 | 42,736 | 0 |

(Three runs with different random numbers. A consumer can see messages whose producer never got an answer. So there are more of those.)

```bash
MK_CRASH_ROUNDS=150 build/release/tests/crash_test
MK_CRASH_ROUNDS=120 build/release/tests/replication_crash_test
MK_POWER_RUNS=60 build/release/tests/power_failure_test
```

## What these results do not show

- **One machine, one disk.** Other disks have other flush times, and experiment 1 depends on them directly.
- **WSL2 is a virtual machine.** The disk is a file on a Windows disk. On real hardware, the numbers would be different.
- **Three short runs** show large differences reliably, such as 15 times. They are not enough for differences of 10 or 20%.
- **Clients and broker share the CPU** in experiments 2, 3 and 6, so the broker alone could be faster.
- **No network between the servers.** In experiment 6 the leader and its followers share one laptop, one disk and one processor. With separate machines, each message would also have to travel, but the servers would not take time from each other.
- **No comparison with Kafka.** It does much more, such as choosing a new leader by itself, and was not measured here.
- **No real power failure.** Experiment 7 simulates it.

## Where the ideas come from

None of the basic ideas is new. The work here was to build them, to find out where they pay off, and to test what happens when things fail.

| Source | What it describes | In mini-kafka |
|---|---|---|
| Kreps, Narkhede, Rao: [Kafka: a Distributed Messaging System for Log Processing](https://people.csail.mit.edu/matei/courses/2015/6.S897/readings/kafka.pdf), NetDB 2011 | partitions as segment files, offsets, a checksum per message, `sendfile`; messages become visible only after a flush | The same. One difference: in the paper, an offset is a position in bytes. Here messages are counted, so a sparse index has to translate. |
| DeWitt et al.: [Implementation Techniques for Main Memory Database Systems](https://www2.eecs.berkeley.edu/Pubs/TechRpts/1984/246.html), SIGMOD 1984 | one disk write commits a whole group of transactions; the authors already call the idea folklore | Experiment 1 |
| Rosenblum, Ousterhout: [The Design and Implementation of a Log-Structured File System](https://doi.org/10.1145/146941.146943), ACM TOCS 1992 | a whole file system as a log, divided into segments | The same basic idea, for one kind of data |
| Pillai et al.: [All File Systems Are Not Created Equal](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai), OSDI 2014 | file systems may save changes in a different order than programs expect; 60 weaknesses in 11 widely used programs | The simulated disks of experiment 7 look for such mistakes |
| Rebello et al.: [Can Applications Recover from fsync Failures?](https://www.usenix.org/conference/atc20/presentation/rebello), USENIX ATC 2020 | after a failed `fsync`, ext4, XFS and Btrfs treat the unsaved data as saved, so trying again does not help | After a failed flush, the partition refuses writes until the restart, and recovery checks what is really there |
