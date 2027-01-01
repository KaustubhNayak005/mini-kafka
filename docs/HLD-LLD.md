# mini-kafka: high-level and low-level design

This file explains how mini-kafka is built, first from far away (**HLD**, high-level design: which parts exist and how they work together), then from close up (**LLD**, low-level design: classes, data structures, algorithms, locks). Every statement names the code it comes from, so you can check it.

**How to study it**

1. Read part 1 and look at the six pictures. Then explain each picture aloud without looking at the text.
2. Read part 2 with the named source file open next to it.
3. Do part 4. If you cannot answer a question, its section number tells you where to look.

New words such as *offset*, *segment* or *fsync* are explained from zero in [LEARN.md](LEARN.md). The reasons behind the design are discussed in more depth in [ARCHITECTURE.md](ARCHITECTURE.md), every byte of the protocol is in [PROTOCOL.md](PROTOCOL.md), and the measurements are in [EVALUATION.md](EVALUATION.md).

## The project in one minute

mini-kafka is a **small message broker for Linux**, written in C++20 without libraries (only the tests use GoogleTest). Programs send it messages over TCP. It saves them in append-only files. Other programs read them later, at their own speed, and continue where they stopped.

Three problems make it interesting:

- **Not losing anything.** A confirmed message must survive a crash at any moment.
- **Being fast anyway.** Waiting for a disk takes milliseconds, so waiting has to be shared.
- **Bad messages.** A message that nobody can handle must not block the others and must not vanish.

A second server can keep a copy of everything and take the first one's place, but only when a person tells it to. So it has **replication, but no automatic failover**. It is also not compatible with Kafka's own protocol. Section 1.9 has the full list.

---

# Part 1: High-level design

## 1.1 What it has to do

| It must | It should | Left out on purpose |
|---|---|---|
| save messages in order, per partition | never lose a confirmed message when the broker is killed | choosing a new leader automatically |
| let any number of groups read the same messages | with `--fsync always`, also survive a power failure | automatic sharing when consumers come and go |
| remember how far each group has read | serve many connections with few threads | exactly-once delivery |
| retry failed messages, then set them aside | limit the memory that clients can use | passwords and encryption |
| delete old messages by age or size | start quickly after a crash | Kafka's own protocol |
| keep a copy on another server, if asked to | then also survive the loss of a whole disk | reading from copies |

## 1.2 The whole system

![Clients talk to one broker process; its network thread hands requests to worker threads, which use topics and groups, which are kept in files](diagrams/hld-system.svg)

| Part | Job | Why it is separate |
|---|---|---|
| **Network thread** | watches all connections with `epoll`, collects bytes until a request is complete, sends answers | One thread is enough, because it never does file work itself. The exception is `sendfile()`, see 1.5. |
| **Worker threads** | decode a request, read or write files, build the answer | An fsync takes milliseconds. Only the worker waits, not every other client. |
| **Topics** | a topic has 1 to 1,024 partitions; each is a log of its own | Partitions do not share a lock or a file, so they can work in parallel. |
| **Consumer groups** | who owns which partition, how far the group has read, how often a message failed | Reading removes nothing. Progress is only a number per group and partition. |
| **Background thread** | flushes group progress (and, with `--fsync interval`, the logs), deletes old segments | Nobody should wait for housekeeping. |

On a machine with 16 logical CPUs, the broker runs 18 threads: 1 network, 16 workers, 1 background. A follower (1.10) has one more, and up to four for each topic.

*Code:* `serve()` in [src/server/main.cpp](../src/server/main.cpp), `Broker::Impl` in [src/broker/broker.cpp](../src/broker/broker.cpp), `Server` in [src/network/server.h](../src/network/server.h)

## 1.3 How the data is stored

![A topic is split into partitions, a partition into segment files, a segment into records](diagrams/hld-storage.svg)

The picture shows a real case: messages of 1,000 bytes without a key, sent one at a time, with the default segment size of 64 MiB. Each record takes 1,034 bytes, so the first file ends after 64,902 records, and the next one is named after its first offset.

- **Partition:** the unit of order and of parallel work. Messages with the same key always go to the same partition.
- **Segment:** a file is closed at 64 MiB and the next one is started. Old data is deleted one whole file at a time, and only the last file has to be checked after a crash.
- **Sparse index:** not every message has an entry, only about one per 4 KB. That is small enough to keep in memory.
- **Record:** has the same bytes on disk and on the network. Section 1.5 depends on this.

*Code:* [src/storage/record.h](../src/storage/record.h), [src/storage/segment.h](../src/storage/segment.h)

## 1.4 The write path

![A produce request passes through the network thread and a worker into the log, is flushed, and is then confirmed](diagrams/hld-write-path.svg)

1. The client library collects messages into a **batch** and sends it as one request.
2. TCP delivers a stream without boundaries. Every request starts with its size, so the network thread knows when it is complete.
3. The worker calls `Log::append`. Under the partition's lock, the records get the next offsets and checksums, and go to the end of the file with one `pwrite`.
4. With `--fsync always`, the worker waits for the disk. Several requests share one flush: **group commit** (2.4).
5. Only now can consumers see the messages. Otherwise a consumer could act on a message that a power failure then takes back. (In the other two modes they are visible right after step 3.)
6. and 7. The answer contains the offset of the first message. So an answer means "saved", not "received".

| `--fsync` | Step 4 | Broker is killed | Power failure |
|---|---|---|---|
| `always` (default) | wait for the disk | nothing confirmed is lost | nothing confirmed is lost, if the disk keeps its word |
| `interval` | skip it; the background thread flushes every 200 ms | nothing confirmed is lost | the last moments can be lost |
| `never` | skip it; Linux decides | nothing confirmed is lost | whatever Linux had not written can be lost |

Why does killing the broker lose nothing, even with `never`? After `pwrite`, the data belongs to Linux, not to the broker. Linux survives the broker and still writes it.

*Code:* `Broker::Impl::produce`, `Log::append`, `Log::sync_through`

## 1.5 The read path

![A fetch is answered with a description of a piece of a file, which the kernel sends to the socket](diagrams/hld-read-path.svg)

The worker does not load the messages. It only finds out **where** they are: this file, this position, this many bytes. For that it reads a few kilobytes of the file (2.3). Then `sendfile()` lets the kernel copy the messages from the file to the socket, without a detour through the broker's own memory. This is often called **zero copy**, although the kernel still has to handle the data.

If there is nothing to read, the request is not answered but **parked** (long polling), for as long as the consumer allows, at most 60 seconds.

**The price:** if the data is no longer in memory, `sendfile()` waits for the disk, and it runs on the network thread. A consumer reading very old data can cause short pauses for everybody.

*Code:* `Broker::Impl::fetch`, `Log::read`, `Server::send_output`

## 1.6 Consumer groups and messages that fail

![Each consumer has a fixed share of the partitions; a failing message is copied to a dead-letter topic before the group moves on](diagrams/hld-groups.svg)

- **Sharing:** a consumer says "I am number 1 of 3" and gets every partition where `partition % 3 == 1`. It owns them as long as its connection is open. A second consumer with the same number is refused.
- **Progress:** the group commits the offset it wants to continue from. `Consumer::run` commits once per partition and poll, not after every message.
- **Retries:** if the handler throws an exception, the client reports the failure. The broker counts it and answers how long to wait. With the default settings a message is tried 5 times, with pauses of 1, 2, 4 and 8 seconds.
- **Dead letters:** after the last try the message goes to `<topic>.dlq`, with its origin and the reason in its headers.

**The order of the last two steps matters.** The copy is flushed first, then the group moves on. A crash in between leaves the message in both places. The other way round, it could be in neither.

*Code:* `GroupCoordinator::join`, `commit` and `nack` in [src/broker/group_coordinator.cpp](../src/broker/group_coordinator.cpp), `Consumer::Impl::process` in [client/consumer.cpp](../client/consumer.cpp)

## 1.7 Starting after a crash

![The last segment is checked from the start and cut at the first bad record](diagrams/hld-recovery.svg)

A crash can leave half a record at the end of a file. At the next start, the broker reads the last segment from its beginning and cuts it at the first record that is incomplete, damaged or out of sequence. With `--fsync always`, such a record was never confirmed, so no promise is broken.

If good records follow the bad one, it is not the usual unfinished end. Then the part that is cut off is kept in a `.damaged` file, and the broker prints a warning.

*Code:* `Segment::recover` in [src/storage/segment.cpp](../src/storage/segment.cpp)

## 1.8 The decisions, and what each one costs

| Decision | Simpler alternative | Why | The price |
|---|---|---|---|
| Append-only log | change records in place | writing in sequence suits disks; saved data is never touched again, so it can be read without a lock | old data goes only by whole files |
| Segments | one big file | deleting is easy; a restart checks one file only | more files, and a flush whenever one is finished |
| Sparse index | an entry for every message | small enough for memory | a short scan at the end of each search |
| Group commit | every request flushes for itself | many requests share one slow flush | a request may wait for the flush before its own |
| `epoll` + worker threads | one thread per connection | thousands of idle clients cost no threads | harder code: states, hand-over, wake-ups |
| `sendfile()` | read, then send | less CPU time for large fetches | can block the network thread on old data |
| Fixed shares in a group | automatic rebalancing | no heartbeats, no coordination protocol | if a consumer stays away, its partitions wait |
| At-least-once | exactly-once | simple and safe | handlers must cope with repeats |
| Group progress flushed in the background | flush every commit | consumers do not wait for the disk | a power failure can cause repeats |
| Fixed roles for leader and follower | elect a leader automatically | no votes, no terms, no agreement between servers | a person has to react when the leader is lost |
| Producers wait for exactly N followers | go on without slow ones, like Kafka | "confirmed" always means the same | they stop when a needed follower is away |

Five of these are measured against the alternative or with different settings in [EVALUATION.md](EVALUATION.md): segments, the sparse index, group commit, `sendfile()` and waiting for followers.

## 1.9 What it promises, and what it does not

**At-least-once delivery.** A confirmed message reaches every group that reads the topic, unless retention deletes it first. It can arrive twice:

- The connection breaks before the producer hears the answer. The producer sends the batch again.
- A consumer dies after handling a message and before committing it.

**Not there:** automatic failover, automatic rebalancing, exactly-once delivery, transactions, compression, log compaction by key, passwords, encryption, Kafka compatibility, and any system other than Linux.

## 1.10 A copy on a second server

```mermaid
flowchart LR
    P[Producers] -->|Produce| L
    L[Leader] -->|confirmed messages only| C[Consumers]
    F1[Follower 1] -->|Fetch from 118| L
    F2[Follower 2] -->|Fetch from 110| L
    L --> D0[(saved up to 120)]
    F1 --> D1[(saved up to 118)]
    F2 --> D2[(saved up to 110)]
```

(Here "up to 120" means: everything before 120.)

- **The leader** is the broker that clients use. **A follower** is the same program, started with `--follow HOST:PORT`. It copies every topic, with the same offsets, and refuses clients.
- **One rule keeps the copies equal:** the leader saves first, only then may a follower copy. So a follower can be behind, but never ahead.
- **The question is the receipt.** "Give me 118" means "I have saved everything before 118".
- **The confirmed end.** With `--wait-for-followers 1`, everything before 118 counts in this picture, with 2 everything before 110. Producers get their answer, and consumers their messages, only up to there. Otherwise a consumer could act on a message that is lost together with the leader.
- **No automatic failover.** If the leader is lost, a person starts the follower without `--follow`.

What happens when a follower restarts, is too far behind, or has something else than the leader is described in [REPLICATION.md](REPLICATION.md#when-something-goes-wrong).

*Code:* `Follower` in [src/broker/follower.cpp](../src/broker/follower.cpp), `ConfirmedEnd` in [src/broker/follower_progress.cpp](../src/broker/follower_progress.cpp)

---

# Part 2: Low-level design

## 2.1 The classes

![The server owns connections and workers and calls a handler, the broker; the broker owns topics, offsets and groups; a topic owns logs, a log owns segments](diagrams/lld-classes.svg)

The network layer knows nothing about messages or topics. It only knows the interface `Handler`, and `Broker` implements it. This is **dependency inversion**: the tests give the server small handlers of their own, and the server could carry a different protocol.

| Class | Main data | Main functions |
|---|---|---|
| `net::Server` | `unordered_map<id, Connection>`, queue of finished replies | `run`, `receive`, `start_next`, `dispatch`, `collect_finished`, `send_output` |
| `net::WorkerPool` | `deque` of jobs, mutex, condition variable | `submit`, `stop` |
| `Broker` | `TopicManager`, `OffsetStore`, `GroupCoordinator`, and the background thread | `handle`, `disconnected` |
| `TopicManager` | `map<name, shared_ptr<const Topic>>` | `create`, `get`, `dead_letter_topic_for` |
| `Log` | `vector<shared_ptr<Segment>>`, oldest first | `append`, `read`, `flush`, `enforce_retention`; for followers `append_copy`, `restart_at` |
| `Segment` | file descriptor, size, `vector<IndexEntry>` | `append`, `seal`, `recover`, `index_floor`, `find_position` |
| `GroupCoordinator` | `map<(group, topic), map<partition, connection>>` | `join`, `commit`, `nack`, `release` |
| `OffsetStore` | `map<(group, topic, partition), (offset, attempts)>` | `get`, `put`, `flush` |
| `ConfirmedEnd`, one per partition of a leader that waits | `map<follower, offset>`, the confirmed end | `saved_by`, `end` |
| `ConnectedFollowers` | which connection belongs to which follower | `seen`, `disconnected`, `count` |
| `Follower`, only in a follower | one thread for the list of topics, up to four per topic | `find_topics`, `copy_topic`, `take` |

**Who keeps what alive?** An answer that still has to be sent holds a `shared_ptr` to its segment (`FileSlice::owner`). If retention deletes the file meanwhile, the open file descriptor keeps the data readable until the answer is out.

## 2.2 The record

All numbers are little-endian (lowest byte first).

| Field | Size | |
|---|---|---|
| length | 4 | size of everything after the checksum |
| checksum | 4 | CRC32C of the length and of everything after the checksum |
| offset | 8 | |
| timestamp | 8 | milliseconds |
| key | 4 + n | |
| value | 4 + n | |
| headers | 2, then for each 2 + n and 4 + n | count, then name and value |

A record without key and headers needs **34 bytes** in addition to its value.

- **Why does the checksum cover the length?** A damaged length would send the reader to a wrong place. This way it is noticed.
- **Why CRC32C?** It finds accidental damage, and Intel and AMD processors have an instruction for it (SSE 4.2). Without that instruction, a table-based version handles 8 bytes at a time. It does not protect against somebody who changes data on purpose.
- **Limits:** `check_record` treats a length below 26 bytes or above 64 MiB as damage and does not try to read that much.

*Code:* `encode_record` and `check_record` in [src/storage/record.cpp](../src/storage/record.cpp), [src/common/crc32c.cpp](../src/common/crc32c.cpp)

## 2.3 Finding a message

An index entry has 8 bytes: the offset relative to the start of the segment (4 bytes) and the position in the file (4 bytes). `Segment::note_record` adds one when at least 4,096 bytes have passed since the last entry.

```text
Log::read(offset):
    lock the partition
        segment  = last segment whose first offset <= offset       binary search
        hint     = last index entry whose offset <= offset         binary search
        limit    = how far readers may read in this segment
    unlock
    position = walk from hint, record by record, until the offset matches
    return (file, position, length)
```

- **Cost:** O(log segments + log entries), plus a walk over the bytes between two index entries.
- **Why can the walk happen without the lock?** It only touches bytes below `limit`, and those never change again.
- **A wrong index entry is harmless.** Every record contains its own offset. If the walk does not find the right one, it starts again from the beginning of the segment: slower, but correct.

*Code:* `Log::read`, `Segment::index_floor`, `Segment::find_position`

## 2.4 Appending and group commit

```text
Log::append(records):
    lock
        give offsets, encode, compute checksums
        if the segment would get too large: finish it and start a new one
        pwrite all of it at the end                    on failure: cut the file back
        unless --fsync always: readers may see it now
    unlock
    if --fsync always: sync_through(end of my records)

Log::sync_through(offset):
    lock
        sleep while a flush is running and mine is not saved yet
        if mine is saved: return                       somebody else's flush covered it
        flushing = true; end = current end of the log
    unlock
    fdatasync                                          takes milliseconds, without the lock
    lock
        flushing = false; wake everybody
        readers may see everything before end; saved = end
    unlock
```

![Four writers share two flushes](diagrams/lld-group-commit.svg)

Whoever finds no flush running does it, for everybody who has written so far. The others only wait. (Elsewhere you may see these two called "leader" and "followers". That has nothing to do with the servers in 1.10.)

**The limit:** in the running broker, every waiting request occupies a worker. So with 16 workers, at most 16 requests can share a flush. More clients do not help, more workers do (`--workers`).

**A mistake worth knowing.** The first version used a second mutex around the flush instead of a condition variable. It was correct but slow. Writers whose data was already safe still had to get that mutex one after the other, and new writers overtook them. An experiment with 64 writers showed it: only about 1.6 records per flush, and 1% of the writes waited 0.68 seconds or longer. With the condition variable, it is about 32 records per flush and 11 milliseconds (3.2).

**Two details that are easy to get wrong:**

- **A failed fsync is never repeated.** Linux may drop the data and report success the next time. The partition refuses writes until the broker restarts and recovery has looked at what is really there.
- **The order at the end.** First readers may see the records, then `saved` changes. Another thread returns as soon as it sees `saved`, and its own message must be readable by then.

*Code:* [src/storage/log.cpp](../src/storage/log.cpp)

## 2.5 Starting a new segment, recovery and retention

**New segment** (`Log::roll_locked`): flush the old file, create the new one, flush the folder. The old file is completely on the disk before the new one exists. That is why recovery only needs to check the last one.

**Recovery** (`Segment::recover`):

```text
for each record from the start of the last segment:
    stop if it is incomplete, if its checksum is wrong, or if its offset is not the expected one
    otherwise add it to the index
if good records follow the bad one: copy the rest to a .damaged file
cut the file here
flush the file and the folder
```

The cost grows with the size of the last segment, not of the whole log.

**Retention** (`Log::enforce_retention`): every 30 seconds, whole segments are deleted, oldest first: those that are too old, and those without which the partition still has its maximum size. After each deletion the folder is flushed. Otherwise a power failure could bring back an older file but not the one after it, and the log would have a hole.

## 2.6 The network loop

![A connection is reading, busy, waiting or sending](diagrams/lld-connection-states.svg)

One round of `Server::run`:

```text
epoll_wait                       sleep until a socket, the eventfd or a deadline needs attention
for each event                   accept, receive up to 1 MB, or send up to 2 MB
collect_finished                 take replies from the workers, start sending them
check_waiting                    parked requests: is there something now, or is time up?
check_stalled                    cut off clients that stand still in the middle
sweep                            remove closed connections
```

- **One request per connection at a time.** Answers come in order, and handlers need no lock per connection. Meanwhile at most about 64 KB of the next request is read, plus what one `recv` call brings. Then TCP slows the client down: **backpressure**.
- **From worker to network thread.** The worker puts the reply into a list under a mutex and writes to an **eventfd**, a file descriptor that wakes `epoll_wait`.
- **Fairness.** After 1 MB in or 2 MB out, the next connection gets its turn.

**The lost wake-up.** A fetch finds nothing. Before it is parked, a message arrives. Its wake-up finds nobody waiting, and the fetch sleeps although there is data. The solution: after parking, the network thread always checks the condition **once more** (`recheck_waiting_` in `collect_finished`).

**Parking a produce.** With `--wait-for-followers`, a produce is parked as well. When a parked fetch wakes up, it is handled again from the start. A produce must not be, or its messages would be saved twice. So its `Wait` has a function `finish`, and only that is called.

*Code:* [src/network/server.cpp](../src/network/server.cpp)

## 2.7 The protocol

Every request and every answer is a **frame**:

```text
request:  size (4) | version (1) | type (1) | correlation id (4) | body
answer:   size (4) | correlation id (4) | error code (2)         | body
```

The client chooses the correlation id and gets it back, so it can tell which request an answer belongs to. There are 11 request types: Ping, CreateTopic, ListTopics, DescribeTopic, Produce, Fetch, ListOffsets, JoinGroup, Commit, Nack and DescribeGroup.

`ByteReader` checks before every read whether enough bytes are left. A list that claims to have four billion entries therefore fails at the first missing one and does not reserve memory for all of them.

*Code:* [src/protocol/messages.h](../src/protocol/messages.h), [src/common/bytes.h](../src/common/bytes.h)

## 2.8 Groups, commits and failures

```text
join(group, topic, index, count):
    lock
        if another connection owns one of my partitions: refuse
        give up what I had for this group and topic, take partition % count == index
    unlock
    for each of them: continue at the committed offset, but never outside the log

nack(partition, offset, reason):          "everything before is done, this one failed"
    attempts = attempts + 1
    if attempts < max_attempts:
        save (offset, attempts)
        answer: try again after backoff * 2^(attempts - 1), at most 60 s
    else:
        append a copy to topic.dlq and flush it
        save (offset + 1, 0)
```

With `max_attempts = 0`, a message is retried for ever. Messages in a dead-letter topic are never moved again.

Only the owner of a partition may commit or report failures, and a connection has one request at a time. So the progress of a partition never has two writers, and the slow part of `nack` needs no lock.

**Where progress is saved** (`OffsetStore`): every change is appended to `offsets.log`, in the same record format. When the file is at least 4 MiB large and at least twice the size of what is still current, it is replaced by a short one: write a new file, flush it, rename it over the old one. Renaming is atomic, so after a crash there is either the old or the new file.

*Code:* [src/broker/group_coordinator.cpp](../src/broker/group_coordinator.cpp), [src/broker/offset_store.cpp](../src/broker/offset_store.cpp)

## 2.9 The client library

**Producer.** `partition = crc32c(key) % partitions`. Messages without a key are dealt out in turn. A batch is sent at 500 messages or 256 KiB, or when `flush()` is called. There is no timer and no thread of its own: `send()` waits while a full batch is sent. After a broken connection it tries up to 5 more times, with pauses from 100 ms that double each time.

**Consumer.** `poll()` fetches from all its partitions at once and starts with a different one each time, so that a busy partition does not push the others aside. A partition whose message failed is left out until its pause is over, and the others go on. After a lost connection the consumer joins again and continues from the last commit.

*Code:* [client/producer.cpp](../client/producer.cpp), [client/consumer.cpp](../client/consumer.cpp)

## 2.10 Threads and locks

| Lock | Protects | Held during slow work? |
|---|---|---|
| `Log::mutex_`, one per partition | segments, end of the log | during `pwrite`, and during a flush only when a segment is finished |
| `Log::delete_mutex_`, one per partition | deleting segments, one thread at a time | yes, but only other deletions wait |
| `OffsetStore::mutex_` | group progress | during `pwrite`, and while the file is replaced |
| `GroupCoordinator::mutex_` | who owns which partition | no |
| `TopicManager::create_mutex_` | creating topics, one at a time | yes, but only other creations wait |
| `TopicManager::topics_mutex_` (reader/writer lock) | the map of topics | no |
| `Server::finished_mutex_` | replies from the workers | no |
| `WorkerPool::mutex_` | the job queue | no |
| `Broker::Impl::background_mutex` | the signal to stop | no |
| `ConfirmedEnd::mutex_`, one per partition | how far the followers are | no |
| `ConnectedFollowers::mutex_` | which followers are connected | no |
| `Follower::Impl::mutex` | the signal to stop, the last problem printed | no |

- **No deadlock:** only two pairs are ever held at the same time, always in this order: `create_mutex_`, then `topics_mutex_`, and `delete_mutex_`, then the `mutex_` of the same log.
- **Connections need no lock**, because only the network thread touches them. While a worker has a request, the network thread leaves that request's memory alone.
- **The end of the log** is also an atomic number (`readable_offset_`), and so is the confirmed end. Checking parked requests therefore needs no partition's lock.

## 2.11 When something goes wrong

| What happens | What the broker does |
|---|---|
| A write fails, for example because the disk is full | cuts the file back and answers with an error; the partition stays usable (unless cutting back fails too) |
| A flush fails | the partition refuses writes until the restart; the others continue |
| A request is malformed | error answer, then the connection is closed |
| A request claims to be larger than 32 MiB | closes the connection before reserving memory for it |
| Large requests use more than 512 MiB together | cuts off the client with the largest unfinished request |
| A client stops in the middle of a request or answer | cut off after 60 seconds, checked every 15 |
| A client's computer disappears | TCP keep-alive notices after about a minute, its partitions become free |
| A second broker uses the same folder | refuses to start (`flock` on a file named `LOCK`) |
| Too many open files | stops accepting for 100 ms, then tries again |
| `SIGTERM` or Ctrl-C | finishes the requests it has started, closes all connections, flushes, ends |

## 2.12 Inside the follower and the leader

**The follower** has one thread that asks for the list of topics twice a second, and up to four threads per topic that share its partitions. Each of them does this:

```text
repeat:
    for each partition: next = end of my log, checksum = that of my last record
    fetch from `next`                              waits up to 1 s if there is nothing new
    for each partition in the answer:
        records:                append them as they are; then the next fetch reports them
        my `next` is deleted:   delete my old records, continue at the leader's oldest
        my log is longer,
        or the checksum differs: stop copying this partition, delete nothing, say so
```

`Log::append_copy` checks every checksum and that the offsets continue without a gap, before anything is written. Deleting and starting over (`Log::restart_at`) removes the oldest file first and flushes the folder after each one, so that a crash in the middle never leaves a hole.

**The leader** does this for every position in a follower's fetch:

```text
compare its checksum with that of my record before `offset`      different: error 17
saved_by(follower, offset):
    lock
        not beyond the confirmed end: remember nothing
        position[follower] = offset
        if at least N followers are beyond the confirmed end:
            confirmed end = the N-th largest position
    unlock
if something was confirmed: wake the parked producers and consumers
```

**Why must a waiting producer not hold a worker thread?** With 16 workers and 16 waiting producers, nobody would be left to handle the follower's next fetch, which is what they are all waiting for. The test `ManyWaitingProducersDoNotHoldUpTheFollower` has 40 producers.

*Code:* [src/broker/follower.cpp](../src/broker/follower.cpp), [src/broker/follower_progress.cpp](../src/broker/follower_progress.cpp), `note_follower` in [src/broker/broker.cpp](../src/broker/broker.cpp)

## 2.13 Default values

| Setting | Value | Setting | Value |
|---|---|---|---|
| Port | 9092 on 127.0.0.1 | Largest message | 1 MiB |
| Workers | one per CPU, 4 to 16 | Largest request | 32 MiB |
| Segment size | 64 MiB | Connections | 10,000 |
| Index entry | every 4,096 bytes | Fetch, per partition | at most 8 MiB |
| Flush interval | 200 ms | Fetch, in total | at most 16 MiB |
| Retention | off | Longest wait of a fetch | 60 s |
| Attempts per message | 5 | First retry pause | 1 s |
| Followers to wait for | 0 | Longest wait for them | 10 s |

---

# Part 3: Tests and numbers

## 3.1 How it is tested

| Method | What it finds | Result |
|---|---|---|
| 261 tests, run three times: optimised, with AddressSanitizer + UndefinedBehaviorSanitizer, with ThreadSanitizer | wrong results, memory errors, data races | all pass |
| `kill -9` at random moments, restart, check every confirmed message | messages lost in a crash | 450 kills, 142,583 confirmed messages, none lost |
| The same with a leader and a follower; again and again the leader's folder is deleted and the follower takes over | messages that were confirmed too early, or shown to a consumer too early | 1,620 kills, 285 lost disks, 92,464 confirmed messages, none lost |
| Simulated power failure after every single change to a file | a wrong order of writes and flushes | 509,994 possible disks, every one starts and keeps what was promised |
| Log cut off at every byte, and every single byte damaged | mistakes in the recovery | pass |
| Disk errors on purpose: failed writes, failed flushes, full disk | wrong handling of errors | pass |
| Fuzzing with libFuzzer: more than a million invented requests, about 100,000 damaged logs | crashes that nobody thought of | nothing found so far |
| Line coverage | code that no test reaches | about 94% of the lines are reached |

GitHub Actions repeats these for every push, with shorter crash tests, and also checks the demo, the Docker image and the formatting.

**How do you know that a test can fail?** Several were tried against a deliberately broken version. For example, both fuzzers find a planted bug within seconds, and `WritersShareFlushes` fails with the first version of group commit. The replication code was broken in 27 places, one at a time, and each time at least one test failed.

*Code:* [tests/](../tests), [fuzz/](../fuzz), [.github/workflows/ci.yml](../.github/workflows/ci.yml)

## 3.2 The numbers

One laptop, plugged in: Intel i5-12500H, Samsung NVMe SSD, Ubuntu 24.04 in WSL2. Median of three runs. Everything about the method is in [EVALUATION.md](EVALUATION.md).

**The whole system.** 4 producers, 4 consumers, 4 partitions, messages of 100 bytes in batches of 500. Latency is the time from producer to consumer, for single messages at 200 per second.

| `--fsync` | Produce | Consume | Latency p50 | Latency p99 |
|---|---|---|---|---|
| `always` | 583,000 msg/s | 13.0 million msg/s | 2.0 ms | 21 ms |
| `interval` | 3.1 million msg/s | 12.3 million msg/s | 0.5 ms | 1.4 ms |
| `never` | 2.3 million msg/s | 13.0 million msg/s | 0.4 ms | 1.0 ms |

**Single decisions.**

| Decision | Without | With |
|---|---|---|
| Group commit, 64 writers on one log | 545 appends/s, p99 1,104 ms | 12,272 appends/s, p99 11 ms |
| Condition variable instead of a second mutex, same test | 786 appends/s, p99 679 ms | 12,272 appends/s, p99 11 ms |
| `sendfile()`, fetches of 4 MB | 2.6 GB/s, 0.41 CPU seconds per GB | 9.5 GB/s, 0.12 CPU seconds per GB |
| Segments, opening a partition of 1 GB | 0.82 s | 0.06 s |

**Waiting for a follower** is a price and not a gain. With `--fsync always` and 4 producers that send single messages, a request takes 3.7 ms without a follower and 6.9 ms with `--wait-for-followers 1`. All brokers were on the same laptop.

## 3.3 Say it precisely

A number without its conditions is easy to attack in an interview. These are the differences that matter:

| Not correct | Correct |
|---|---|
| "a distributed message broker" | a message broker with leader-follower replication. The roles are fixed; there is no leader election and no automatic failover |
| "highly available" | it keeps a second copy; a person has to switch over |
| "a Kafka clone", "compatible with Kafka" | inspired by Kafka, with its own protocol and far fewer features |
| "exactly-once" | at-least-once: nothing confirmed is lost, but repeats are possible |
| "3 million messages per second", nothing else | 3.1 million per second in batches of 500 messages of 100 bytes, flushed every 200 ms. With a flush before every answer, 583,000. |
| "group commit makes the broker 22 times as fast" | 22 times as many appends with 64 threads on one log. In the whole broker, 16 producers with single messages were 6 times as fast as one. |
| "`sendfile` makes it 3.6 times as fast" | for fetches of 4 MB from memory; no difference up to 16 KB |
| "survives power failures" | tested with simulated power failures; no real one was tried, and it depends on the disk keeping its word |
| "bug-free", "production-ready" | tested as described in 3.1; it has never been used in production |
| "faster than Kafka" | never compared |

---

# Part 4: Check yourself

Answer aloud first. The section in brackets has the answer.

**High level**

1. A producer gets its answer. What exactly has happened by then, in each fsync mode? (1.4)
2. Why are there segments and not one big file? Give two reasons. (1.3, 1.7)
3. Why does a consumer not see a message that is written but not flushed yet? (1.4)
4. Why are both `epoll` and worker threads needed? (1.2)
5. Name two ways in which a message can be delivered twice. (1.9)
6. In which order are the dead letter and the commit saved, and what would go wrong the other way round? (1.6)

**Low level**

7. How does the broker find offset 5,000,000? What does it cost? (2.3)
8. What happens if an index file is damaged? (2.3)
9. 64 clients write to one partition at the same moment, and the broker has 16 workers. How many messages can share a flush, and who does the flush? (2.4)
10. Why is a failed fsync not tried again? (2.4)
11. What is a lost wake-up, and how is it avoided here? (2.6)
12. Retention deletes a file while it is being sent to a consumer. Why does this work? (2.1)
13. Where could a deadlock happen, and why does it not? (2.10)
14. Three followers have everything before 50, 47 and 40, and `--wait-for-followers` is 2. How far may consumers read, and why not further? (1.10)
15. Why does waiting for one follower take about twice as long, and why does a second follower add so little? (1.10, [EVALUATION.md](EVALUATION.md#6-waiting-for-a-follower))
16. A follower has more messages than its leader. How can that happen, and why does it not simply delete them? (1.10, [REPLICATION.md](REPLICATION.md#longer-or-different-why-the-copy-is-not-simply-cut))

**Going further** (none of this is built)

17. What limits the speed of a single partition? *One lock: encoding, checksums and the write happen one request at a time. More partitions help, because each has its own lock.*
18. How would you choose a new leader automatically? *The servers have to agree on one, even when some of them cannot reach each other. Each time in office gets a number, and a server with a newer number does not accept an old leader any more. Only a server that has every confirmed message may win. Raft describes how to do this.*
19. How would you avoid duplicates from producers? *Give each producer an id and number its batches. The broker remembers the last number per producer and partition, and ignores repeats.*

**Exercises in the code**

- Let `Segment::index_floor` always return 0. All tests still pass. Why? What gets slower? Measure it with `minikafka-experiments sparse-index`. (2.3)
- Remove the line `recheck_waiting_ = true;` in `Server::collect_finished`. Which test notices, and how long does it wait? (2.6)
- In `Segment::recover`, replace `if (segment->size_ < found)` with `if (false)`. Which tests fail, and what would happen to a user? (2.5)
