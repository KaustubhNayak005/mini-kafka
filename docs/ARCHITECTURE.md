# Architecture

mini-kafka is a message broker that runs on one machine. Programs send it messages, it writes them to files, and other programs read them later at their own pace. This document explains how it works, why it was built this way, and where its limits are. New to the topic? Start with [LEARN.md](LEARN.md).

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
    T --> L[(Segment files)]
    G --> O[(Offsets file)]
```

| Folder | Job |
|---|---|
| `src/common` | checksums, reading and writing bytes, file helpers, error codes |
| `src/storage` | one partition's log: records, segments, index, recovery, retention |
| `src/protocol` | the messages on the wire ([PROTOCOL.md](PROTOCOL.md)) |
| `src/network` | connections: epoll loop, worker threads, sending |
| `src/broker` | topics, consumer groups, retries, request handling |
| `client`, `cli`, `bench` | client library, command-line tool, benchmark |

Each layer knows only the ones below it. The network layer knows nothing about topics: it hands frames to a `Handler` and sends back what it returns. The storage layer knows nothing about networking.

## Life of a produce

1. The network thread reads bytes from the socket until a whole frame has arrived. TCP delivers a stream without boundaries, so every frame starts with its size.
2. A worker thread takes the frame, decodes it and checks it.
3. The partition's `Log` is locked. The records get the next offsets, are encoded with checksums, and are written to the end of the active segment with one `pwrite` call.
4. With `--fsync always` the worker then waits until the data is on the disk (see [group commit](#group-commit)).
5. The new records become readable, and waiting consumers are woken.
6. The reply with the first offset goes back to the network thread, which sends it.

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

If a write fails while the broker is running, for example because the disk is full, the file is cut back to its previous size and the producer gets an error. The log stays usable.

### What the fsync settings promise

`write()` hands data to Linux, which keeps it in memory and writes it to the disk later. `fsync` waits until it is really there. (The code uses `fdatasync`, which skips metadata that is not needed to read the data back.)

| `--fsync` | The producer gets its answer when... | Broker is killed | Power fails |
|---|---|---|---|
| `always` (default) | the message is on the disk | nothing lost | nothing lost, if the disk itself is honest |
| `interval` | Linux has the message; a flush follows shortly | nothing lost | can lose the time since the last flush |
| `never` | Linux has the message | nothing lost | can lose whatever Linux had not written yet |

"Lost" here means confirmed messages. Messages that were never confirmed may or may not survive.

Killing only the broker loses nothing in any mode, because the data is already in the kernel's memory, which survives the process.

**A failed fsync is final.** After an error, Linux may drop the data and report success the next time. Trying again could therefore confirm messages that are gone. The partition refuses writes until the broker is restarted, and recovery finds out what is really on the disk.

### Group commit

One fsync per message would limit every partition to what the disk can flush per second. Instead, producers share:

```mermaid
sequenceDiagram
    participant A as Producer A
    participant B as Producer B
    participant C as Producer C
    participant D as Disk
    A->>D: write, then fsync #1
    Note over B,C: write their records while the disk is busy,<br/>then wait for the flush lock
    D-->>A: fsync #1 done
    B->>D: fsync #2 (covers B and C)
    D-->>B: fsync #2 done
    Note over C: finds its record already flushed,<br/>returns without an fsync of its own
```

The busier the partition, the more messages share one flush. Two locks make this work: one protects the log for the short time of a write, the other is held during the flush, so writing continues while the disk works.

### The readable end

Consumers only see records up to the *readable end*. With `always`, that is the last record on the disk, not the last one written. Otherwise a consumer could act on a message that then disappears in a power failure, and another message would later get the same offset.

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
- **Limits.** Frame size and number of connections are capped. A frame that claims to be larger ends the connection before memory is reserved for it.

### Long polling without lost wake-ups

A consumer that has read everything would otherwise have to ask again and again. Instead it says how long it is willing to wait. If there is nothing to read, the handler returns a condition ("is there anything after offset 57?") and the network thread parks the request.

The dangerous moment is between "I looked and found nothing" and "I am now waiting". A message that arrives in between would wake nobody. So the network thread checks the condition once more **after** the request is parked. A message that came earlier is seen by that check, and one that comes later triggers a wake-up.
