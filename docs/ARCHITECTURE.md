# Architecture

mini-kafka is a small message broker. Programs send it messages, it writes them to files, and other programs read them later at their own pace. A second server can keep a copy of everything. This document explains how it works, why it was built this way, and where its limits are. New to the topic? Start with [LEARN.md](LEARN.md). For pictures and a tour of the classes, see [HLD-LLD.md](HLD-LLD.md). For measurements, see [EVALUATION.md](EVALUATION.md).

## The parts

```mermaid
flowchart LR
    P[Producer] -->|TCP| N
    C[Consumer] -->|TCP| N
    subgraph Broker process
        N[Network thread<br/>epoll] -->|complete requests| W[Worker threads]
        W -->|replies| N
        W --> T[Topics and<br/>partitions]
        W --> G[Consumer groups]
        M[Background thread] -->|flush, delete old| T
    end
    F[Follower<br/>another broker] -->|TCP, asks like a consumer| N
    T --> L[(Segment files)]
    G --> O[(Offsets file)]
```

| Folder | Job |
|---|---|
| `src/common` | checksums, reading and writing bytes, file helpers, error codes |
| `src/storage` | one partition's log: records, segments, index, recovery, retention |
| `src/protocol` | the messages on the wire ([PROTOCOL.md](PROTOCOL.md)) |
| `src/network` | connections: epoll loop, worker threads, sending |
| `src/broker` | topics, consumer groups, retries, request handling, followers |
| `client`, `cli`, `bench` | client library, command-line tool, benchmark |

Each layer knows only the ones below it. The network layer knows nothing about topics: it hands frames to a `Handler` and sends back what it returns. The storage layer knows nothing about networking. One arrow goes the other way: a broker that follows another one uses the client library, because to its leader it is a client.

## Life of a produce

1. The network thread reads bytes from the socket until a whole frame has arrived. TCP delivers a stream without boundaries, so every frame starts with its size.
2. A worker thread takes the frame, decodes it and checks it.
3. The partition's `Log` is locked. The records get the next offsets, are encoded with checksums, and are written to the end of the active segment with one `pwrite` call.
4. With `--fsync always` the worker then waits until the data is on the disk (see [group commit](#group-commit)).
5. The new records become readable, and waiting consumers are woken.
6. With `--wait-for-followers` the request is now parked until enough [followers](#followers) have the records too. No thread waits for that.
7. The reply with the first offset goes back to the network thread, which sends it.

So an answer means "saved", not "received".

## Life of a fetch

1. A worker finds the segment that contains the wanted offset, by binary search over the segments' first offsets.
2. The sparse index gives a nearby position in the file. From there, a short scan over record lengths finds the exact byte.
3. The reply is not the data but a description of it: this file, this position, this many bytes.
4. The network thread sends the small header, then calls `sendfile()`, which copies the records from the file to the socket inside the kernel. They never pass through the broker's own memory. This works because records look the same on disk and on the wire.

If nothing is there to read, the fetch is parked instead (see [long polling](#long-polling-without-lost-wake-ups)).

## Storage

Each partition is a folder of segment files, named after the first offset they hold:

```text
topics/orders/0/
  00000000000000000000.log      records, back to back
  00000000000000000000.index    "offset 57 starts at byte 4,130", about every 4 KB
  00000000000000081920.log      the active segment: the only one being written
  00000000000000081920.index
```

A record is a length, a CRC32C checksum, and the body: offset, timestamp, key, value and headers. The checksum covers the length too, so damage there is noticed as well. [PROTOCOL.md](PROTOCOL.md#record) has the exact layout.

**Why only append?** Writing at the end is what disks do fastest, nothing already saved is ever put at risk, and readers need no lock on data that can no longer change.

**Why segments?** Old data can be deleted by removing a whole file. Restarting after a crash only has to check the last segment.

**Why a sparse index?** An entry for every record would be large. One entry about every 4 KB fits in memory and leaves a scan of a few KB. The index is only a shortcut: it can be rebuilt from the `.log` file, so it does not need the same protection. A missing or damaged index is rebuilt, and an entry that is wrong but looks plausible leads to a slower search, not to wrong data.

### Recovery

A crash can stop a write halfway, leaving part of a record at the end of the file. On startup the broker reads the last segment from the beginning, checks every checksum and offset, and cuts the file at the first record that is incomplete, damaged or out of sequence.

Earlier segments are not scanned. A segment is flushed to disk completely before the next one is created, so a half-written end can only be in the last one.

If complete, valid records follow the bad one, this was not an interrupted write but damage in the middle. The part that is cut off is then kept in a `.damaged` file, because someone may want to rescue it, and the broker prints a warning that names the file.

If a write fails while the broker is running, for example because the disk is full, the file is cut back to its previous size and the producer gets an error. The log stays usable. Should even the cutting back fail, half a batch is stuck in the file. The partition then refuses writes until the broker is restarted and recovery has cleaned up.

**File names have to be saved too.** Creating or deleting a file changes its folder, and a folder has its own fsync. A new segment is only used once its name is on the disk. Old segments are deleted one at a time, oldest first, with the folder flushed after each one, so that a power failure cannot bring back an older segment without the one that follows it.

### What the fsync settings promise

`write()` hands data to Linux, which keeps it in memory and writes it to the disk later. `fsync` waits until it is really there. (The code uses `fdatasync`, which skips metadata that is not needed to read the data back.)

| `--fsync` | The producer gets its answer when... | Broker is killed | Power fails |
|---|---|---|---|
| `always` (default) | the message is on the disk | nothing lost | nothing lost, if the disk itself is honest |
| `interval` | Linux has the message; a flush follows shortly | nothing lost | can lose the time since the last flush |
| `never` | Linux has the message | nothing lost | can lose whatever Linux had not written yet |

"Lost" here means confirmed messages. Messages that were never confirmed may or may not survive.

Killing only the broker loses nothing in any mode, because the data is already in the kernel's memory, which survives the process.

**A failed fsync is final.** After an error, Linux may drop the data and report success the next time. Trying again could therefore confirm messages that are gone. The partition refuses writes until the broker is restarted, and recovery finds out what is really on the disk. Linux also reports such an error only once per open file. If two threads flush the same file at the same moment, only one of them hears about it, so each of them checks afterwards whether the other one failed.

### Group commit

One fsync per message would limit every partition to what the disk can flush per second. Instead, producers share:

```mermaid
sequenceDiagram
    participant A as Producer A
    participant B as Producer B
    participant C as Producer C
    participant D as Disk
    A->>D: write, then fsync #1
    Note over B,C: write their records while the disk is busy,<br/>then wait for the flush to end
    D-->>A: fsync #1 done
    B->>D: fsync #2 (covers B and C)
    D-->>B: fsync #2 done
    Note over B,C: both return at once
```

The busier the partition, the more messages share one flush. The log's lock is only held for the short time of a write, not during the flush, so writing continues while the disk works.

Who waits, and how, matters more than it seems. At first there was a second lock around the flush. Everybody whose record was already safe still had to queue for that lock to find out, and new arrivals overtook them: 64 writers got only about 1.5 records into each flush. Now one thread flushes, the others wait on a condition variable, and everybody covered is released together. That brought about 30 records into each flush.

Through the broker, at most one request per worker thread can wait for the disk, so the number of workers limits how many requests share a flush. Each of them can carry a whole batch.

### The readable end

Consumers only see records up to the *readable end*. With `always`, that is the last record on the disk, not the last one written. Otherwise a consumer could act on a message that then disappears in a power failure, and another message would later get the same offset.

With `--wait-for-followers` the same thought goes one step further: a message could disappear together with the leader. So consumers then see only what enough followers have as well, up to the *confirmed end*.

### Retention

By size (`--retention-bytes`) or by age (`--retention-ms`), whole segments are deleted, oldest first. The active segment is never deleted. A consumer that is reading a deleted file finishes undisturbed, because the open file stays valid until the last reader lets go. A consumer that falls behind retention continues with the oldest message left, and the client counts what it skipped.

## Network

One thread watches every connection with `epoll` and never waits for anything else. File work goes to a small pool of worker threads. Finished replies come back through a queue, and an `eventfd` wakes the network thread.

```mermaid
sequenceDiagram
    participant S as Socket
    participant N as Network thread
    participant W as Worker
    S->>N: readable
    N->>N: collect bytes until a frame is complete
    N->>W: frame
    W->>W: read or write files
    W->>N: reply (queue + eventfd)
    N->>S: header, then sendfile()
```

**Why not one thread per connection?** It is simpler, but thousands of mostly idle consumers would mean thousands of threads. **Why not epoll alone?** An fsync takes milliseconds, and every other connection would have to wait for it.

- **Order.** A connection has one request in progress at a time, so its answers come in order and handlers need no locks per connection.
- **Backpressure.** While a request is in progress, only a little of the next one is read. The kernel's buffers then fill up, and TCP slows the sender down. A client that does not read its answers holds up only itself.
- **Taking turns.** A connection may move 1 MB in or 2 MB out, then the others get their turn. Otherwise one client with a fast network and a lot to do could keep the only network thread for itself.
- **Limits.** Frame size, number of connections and the memory for large requests are capped. A frame that claims to be larger ends the connection before memory is reserved for it.
- **Standing still.** A client that stops for 60 seconds in the middle of a request or an answer is cut off. It would hold on to memory, or to a deleted segment whose disk space cannot be freed until the last reader lets go. An idle connection may stay open for ever.

### Long polling without lost wake-ups

A consumer that has read everything would otherwise have to ask again and again. Instead it says how long it is willing to wait. If there is nothing to read, the handler returns a condition ("is there anything after offset 57?") and the network thread parks the request.

The dangerous moment is between "I looked and found nothing" and "I am now waiting". A message that arrives in between would wake nobody. So the network thread checks the condition once more **after** the request is parked. A message that came earlier is seen by that check, and one that comes later triggers a wake-up.

A produce that waits for followers is parked in the same way, with one difference. A fetch is simply handled again when it wakes up. A produce must not be, or its messages would be saved twice. It brings its last step along instead: check the confirmed end, and answer.

## Topics and partitions

A topic is split into partitions, each with its own log, lock and numbering. Order is guaranteed within a partition, not across them. The client library sends messages with the same key to the same partition, so everything about one customer stays in order while different partitions work in parallel.

## Consumer groups

A group is a set of consumers that share the work. The broker remembers one position per group, topic and partition: the **committed offset**, which is the next message to read.

Assignment is fixed: a consumer says "I am number 1 of 3" and gets every partition where `partition % 3 == 1`. The partitions are leased to its connection and freed when it closes. If two consumers claim the same number, the second is refused, so two of them never work through the same partition at once.

Kafka moves partitions automatically when consumers come and go. That needs heartbeats, timeouts and a coordination protocol, and it is one of the hardest parts of Kafka. Here it was left out on purpose. The price: if one of three consumers stays away, its partitions wait until it is back.

Committed offsets are kept in a small append-only file of their own, `offsets.log`, which uses the same record format. When most of it is out of date, it is replaced by a new file with only the latest values, in one atomic step (write a new file, flush it, rename it over the old one).

A commit is in the file before it is confirmed, so it survives a killed broker. It is flushed to disk in the background, not at once. A power failure can therefore undo the last moment of commits, and those messages are delivered again. That fits the delivery guarantee below and saves every consumer from waiting for the disk. In the same way, a committed offset beyond the end of the log, which a power failure can cause with `interval` or `never`, is moved back to the end.

A consumer whose computer disappears without closing the connection is noticed by TCP keep-alive after about a minute. Until then its partitions stay leased.

### Retries and dead letters

A message that a consumer cannot handle must not block everything behind it for ever, and must not disappear either.

```mermaid
flowchart TD
    A[Read message] --> B{Handler<br/>succeeded?}
    B -->|yes| C[Commit next offset]
    B -->|no| D[NACK: count the failure]
    D --> E{max attempts<br/>reached?}
    E -->|no| F[Wait: 1 s, 2 s, 4 s...<br/>at most 1 minute] --> A
    E -->|yes| G[Copy to topic.dlq<br/>and flush it]
    G --> C
```

The broker keeps the number of failures next to the committed offset, so it survives restarts of both sides. Only the partition with the failing message waits; the consumer carries on with its others.

The order of the last two steps matters: the copy is flushed **before** the group moves on. A crash in between leaves the message in both places. The other way round it could be in neither.

The copy keeps its key, value, timestamp and headers. More headers say where it came from, which group gave up, after how many attempts, and why. The dead-letter topic is an ordinary topic that can be read like any other. Messages in it are never dead-lettered again.

## Followers

A follower is a second broker, started with `--follow HOST:PORT`, that copies every topic of its leader with the same offsets. [REPLICATION.md](REPLICATION.md) explains all of it. The main decisions:

- **Fixed roles, no automatic failover.** If the leader is lost, a person starts the follower without `--follow`. Choosing a new leader automatically needs agreement between servers (Raft is the usual answer) and is not here.
- **The follower asks, the leader answers.** It uses the normal Fetch request. Asking for offset 43 means "I have saved everything before 43", so no extra confirmation is needed.
- **The leader saves first.** So a follower can be behind, but never ahead or different. If it is anyway, the leader has lost something. The follower then stops and deletes nothing.
- **`--wait-for-followers N`** (default 0) decides when a message counts: after the leader has saved it, or after N followers have as well. Until then the producer waits and consumers do not see it. If fewer than N followers are connected, producers are refused at once and nothing is saved.

**Why no list of followers that are "in sync", as Kafka has it?** Kafka removes a slow follower from that list and goes on without it. That keeps producers going, but then "confirmed" means fewer copies than one might think, unless a second setting guards it. Here N always means N. The price is that producers stop when a needed follower is away.

## Delivery guarantee

**At least once.** A confirmed message reaches every group, but possibly more than once:

- A producer whose connection breaks before the answer arrives cannot know whether the message was saved. It sends it again.
- A consumer that dies after handling a message but before committing gets it again.

Handlers should therefore cope with repeats, for example by remembering the IDs of finished orders. Kafka avoids the first kind with numbered producers and the second with transactions; mini-kafka has neither.

## Limits, honestly

- **No automatic failover.** A follower can keep a copy of everything, but a person has to put it in the leader's place, and has to make sure that the old leader stays off. Without a follower, a broken disk means that the messages are gone.
- **Group positions are not copied.** After a takeover every group starts at the oldest message and gets a lot again.
- **No security.** No passwords and no encryption. The broker listens on `127.0.0.1` unless told otherwise. Do not open it to a network you do not trust.
- **Power failures are simulated, not real.** A test plays the disk and checks what the log does with everything a power failure could leave behind (see below). Whether `fdatasync` and a real disk do what they say is out of its reach. The simulation covers the messages, not the saved group positions. If those are lost, messages are delivered again.
- **`sendfile()` can hold up the network thread.** Data that is not in memory has to come from the disk, and other connections wait meanwhile. Recent messages are nearly always in memory; a consumer reading very old data can cause short pauses.
- **Damage in older segments is found late.** Only the last segment is checked at startup. Damage elsewhere is noticed when a consumer checks the checksum, or with `minikafka inspect`.
- **Fixed consumer assignment**, as described above.
- **Linux only.** It uses `epoll`, `eventfd` and `sendfile`.

## How it is tested

- **Unit tests** for every layer. Recovery is tested by cutting a file at every possible byte and by damaging every byte in turn.
- **A failing disk**: tests replace `write`, `fsync` and others with versions that fail on request, at the worst possible moment.
- **Power failure**: a test records every change a log makes to its files and pulls the plug after each one. It then builds disks that could be left behind, with everything that was flushed and any part of what was not, and starts the log on each of them. Taking any single safety step out of the storage code makes this test fail.
- **Random input** against every decoder: bad bytes must give an error, never a crash.
- **Sanitizers**: all tests also run with AddressSanitizer, UndefinedBehaviorSanitizer and ThreadSanitizer.
- **Crash tests** start the real server, send messages, stop it with `kill -9` at random moments, restart it and check that every confirmed message is still there.
- **Two servers that are killed**: the same with a leader and a follower. Again and again the leader's folder is deleted and the follower takes over. No confirmed message may be missing, and none that a consumer has seen.
