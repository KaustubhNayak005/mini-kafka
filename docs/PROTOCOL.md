# Protocol

How a client talks to the broker, byte by byte. The code for both sides is in [`src/protocol/messages.h`](../src/protocol/messages.h) and [`messages.cpp`](../src/protocol/messages.cpp). It is this project's own protocol, not Kafka's.

## Basics

A client opens a TCP connection and sends **frames**. The broker answers every request with exactly one frame, in the order the requests arrived. A client may send several requests without waiting, but the broker works on one request per connection at a time.

All numbers are little-endian (lowest byte first). The tables use these types:

| Type | Bytes |
|---|---|
| `u8`, `u16`, `u32`, `u64` | unsigned number of 1, 2, 4 or 8 bytes |
| `i64` | signed number of 8 bytes |
| `bool` | `u8`: 0 is false, anything else is true |
| `str` | `u16` size, then that many bytes (at most 65,535) |
| `bytes` | `u32` size, then that many bytes |
| `list of X` | `u32` count, then that many X |

Times are in milliseconds since 1 January 1970 UTC.

### Request frame

| Field | Type | |
|---|---|---|
| size | `u32` | bytes after this field |
| version | `u8` | always 1 |
| api | `u8` | which request, see below |
| correlation id | `u32` | any number; the answer repeats it |
| body | | depends on the api |

### Response frame

| Field | Type | |
|---|---|---|
| size | `u32` | bytes after this field |
| correlation id | `u32` | copied from the request |
| error | `u16` | 0 if it worked, see [Errors](#errors) |
| body | | if error is 0: depends on the api. Otherwise a `str` with a message for people |

## Requests

| Api | Name | What it does |
|---|---|---|
| 0 | [Ping](#0-ping) | is the broker there? |
| 1 | [CreateTopic](#1-createtopic) | |
| 2 | [ListTopics](#2-listtopics) | |
| 3 | [DescribeTopic](#3-describetopic) | settings of one topic |
| 4 | [Produce](#4-produce) | save messages |
| 5 | [Fetch](#5-fetch) | read messages |
| 6 | [ListOffsets](#6-listoffsets) | first and last position of a partition |
| 7 | [JoinGroup](#7-joingroup) | become a consumer in a group |
| 8 | [Commit](#8-commit) | "everything before this is done" |
| 9 | [Nack](#9-nack) | "this message failed" |
| 10 | [DescribeGroup](#10-describegroup) | how far a group has got |

### 0 Ping

Request and response bodies are empty.

### 1 CreateTopic

Request, a **TopicInfo**:

| Field | Type | |
|---|---|---|
| name | `str` | |
| partitions | `u32` | |
| max attempts | `u32` | failures before a message is dead-lettered; 0 means retry for ever |
| retry backoff | `u32` | pause after the first failure in ms, at most 60,000; doubles after each further one, up to a minute |

The response body is empty. A topic has 1 to 1,024 partitions. Names of topics and groups are 1 to 200 letters, digits, `.`, `_` or `-`, and do not start with a dot.

### 2 ListTopics

The request body is empty. Response: `list of TopicInfo`.

A follower adds its number as a `u64` (see [Followers](#followers)).

### 3 DescribeTopic

Request: name `str`. Response: one TopicInfo.

### 4 Produce

Request:

| Field | Type | |
|---|---|---|
| topic | `str` | |
| partition | `u32` | |
| records | list of: | |
| – timestamp | `i64` | 0 lets the broker fill in the current time |
| – key | `bytes` | empty means no key |
| – value | `bytes` | |
| – header count | `u16` | note: not a `u32` |
| – headers | | for each: name `str`, value `bytes` |

A record can have at most 1,000 headers, and its key, value and headers together may not be larger than the broker's `--max-message-bytes` (1 MiB by default). If one record is refused, nothing is saved.

Response: base offset `u64`. The first record got this offset, and the others follow in order. With `--fsync always` the answer is sent only when the records are on the disk, and with `--wait-for-followers` only when enough followers have saved them too. That wait ends after `--follower-timeout-ms` with error 16.

The records of one request are written together, but a crash during the write can leave only the first few of them. The client then gets no answer.

### 5 Fetch

Request:

| Field | Type | |
|---|---|---|
| topic | `str` | |
| max wait | `u32` | if there is nothing to read yet, wait up to this many ms |
| max bytes | `u32` | per partition |
| positions | list of: | |
| – partition | `u32` | |
| – offset | `u64` | first message wanted |

Response, a list of:

| Field | Type | |
|---|---|---|
| partition | `u32` | |
| error | `u16` | for this partition only, usually 7 (offset out of range) |
| start offset | `u64` | oldest message still stored |
| end offset | `u64` | one past the newest readable message. With `--wait-for-followers`, messages that are not confirmed yet are not readable. Together with error 7 it is the end of everything that is saved, so that a consumer whose messages are not confirmed again yet after a restart of the broker is not told to go back |
| records | `bytes` | [records](#record), back to back |

**The last record may be cut off**, because the broker stops at the size limit rather than looking for a record boundary. Ignore an incomplete record at the end and ask for it again. The first record is always complete, even if it alone is larger than max bytes, so a reader always gets ahead.

Details:

- A request names 1 to 1,024 positions. An unknown topic or partition fails the whole request.
- Max wait is capped at 60 seconds, max bytes at 8 MiB per partition, and one answer carries about 16 MiB of records. Partitions that no longer fit come back empty, without an error. Clients should therefore start with a different partition each time.
- The broker waits only if no partition has anything to report. An error counts as something to report.

### 6 ListOffsets

Request: topic `str`, partition `u32`. Response: start offset `u64`, end offset `u64`, with the same meaning as in Fetch.

### 7 JoinGroup

Request:

| Field | Type | |
|---|---|---|
| group | `str` | |
| topic | `str` | |
| member index | `u32` | "I am consumer number _index_... |
| member count | `u32` | ...of _count_" |

The consumer gets every partition _p_ where _p_ mod _count_ = _index_. They belong to this TCP connection until it closes. If another connection has one of them, the answer is error 9 and nothing changes.

Response, a list of:

| Field | Type | |
|---|---|---|
| partition | `u32` | |
| offset | `u64` | where to continue |
| attempts | `u32` | how often the message there has already failed |

### 8 Commit

Request: group `str`, topic `str`, partition `u32`, offset `u64`. The response body is empty.

The offset is the **next** message to read: after finishing message 41, commit 42. The connection must hold the partition through JoinGroup, or the answer is error 13.

### 9 Nack

Request:

| Field | Type | |
|---|---|---|
| group | `str` | |
| topic | `str` | |
| partition | `u32` | |
| offset | `u64` | the message that failed |
| reason | `bytes` | text, kept with the message if it is dead-lettered |

A Nack also commits everything before that offset. Response:

| Field | Type | |
|---|---|---|
| attempts | `u32` | failures so far, including this one |
| dead-lettered | `bool` | true: the broker moved it away, so continue with offset + 1 |
| retry after | `u32` | if not dead-lettered: ms to wait before trying it again |
| dead-letter topic | `str` | where it went; empty if not dead-lettered |

The dead-letter topic is the topic's name plus `.dlq`. It is created when it is first needed, with as many partitions as the original. The message keeps its key, value, timestamp and headers, and gets these headers in addition:

| Header | |
|---|---|
| `x-original-topic` | |
| `x-original-partition` | as text |
| `x-original-offset` | as text |
| `x-group` | the group that gave up |
| `x-attempts` | as text |
| `x-error` | the reason from the last Nack, at most 1,000 bytes |

A message in a dead-letter topic is never dead-lettered again. It is retried until it works or the consumer commits past it.

### 10 DescribeGroup

Request: group `str`, topic `str`. Response, a list of:

| Field | Type | |
|---|---|---|
| partition | `u32` | |
| has committed | `bool` | false if this group never committed here |
| committed | `u64` | next message to read; meaningless if the flag is false |
| attempts | `u32` | failures of the message at that position |
| start offset | `u64` | |
| end offset | `u64` | |
| owned | `bool` | a consumer is connected for it |

## Followers

A follower is a broker that copies another one, its leader (see [REPLICATION.md](REPLICATION.md)). To the leader it is a client that uses two of the requests above and adds something at the end of each. Everybody else leaves that out, so clients that know nothing about followers keep working.

**Its number** is a random `u64` that it makes up once and keeps in its data folder. It is never 0. The leader uses it to recognise a follower that connects again, or that has several connections.

**ListTopics** with the number tells the leader that a follower is there. It counts as connected until all connections that sent its number are closed.

**Fetch** gets two more fields after the positions:

| Field | Type | |
|---|---|---|
| follower | `u64` | its number |
| checksums | list of `u32` | one for each position: the checksum of the follower's last record, the one just before that offset. 0 if it has no record there |

Asking for an offset then also means **"I have saved everything before it"**. For a follower the leader does three things differently:

- It sends everything it has saved, also what is not confirmed yet, and the end offset in the answer is the end of its log.
- It compares the checksum with its own record before that offset. If they differ, that partition gets error 17 and the position does not count. Nothing is compared if the follower sent 0 or if the leader no longer has that record.
- A position after the end of the leader's log gets error 7 and does not count either.

A broker that is a follower itself answers Ping, ListTopics, DescribeTopic and ListOffsets. Everything else gets error 14.

## Record

Fetch returns records exactly as they are stored on disk, so the broker can send them straight from the file. This is also the format of the `.log` files.

| Field | Type | |
|---|---|---|
| length | `u32` | bytes after the checksum |
| checksum | `u32` | CRC32C over the length field and everything after the checksum |
| offset | `u64` | |
| timestamp | `i64` | |
| key | `bytes` | |
| value | `bytes` | |
| header count | `u16` | |
| headers | | for each: name `str`, value `bytes` |

The length is at least 26 (an empty record) and at most 67,108,864 (64 MiB). Anything else means damage. Readers should check the checksum: the broker checks it when it recovers after a restart, but not on every fetch.

## Errors

| Code | Name | Meaning |
|---|---|---|
| 0 | none | it worked |
| 1 | malformed request | the body could not be read |
| 2 | unknown api | |
| 3 | unsupported version | |
| 4 | invalid argument | for example a bad topic name or a partition that does not exist |
| 5 | unknown topic | |
| 6 | topic exists | |
| 7 | offset out of range | before the start or after the end of the partition |
| 8 | message too large | |
| 9 | partition owned | another consumer of the group has it |
| 10 | storage | the disk reported a problem |
| 11 | corrupt data | a stored record failed its checksum |
| 12 | internal | a bug in the broker |
| 13 | not owner | commit or nack without holding the partition; join first |
| 14 | not the leader | this broker is a follower; the message names its leader |
| 15 | too few followers | fewer are connected than must have a message. Nothing was saved |
| 16 | not confirmed in time | the messages are saved on the leader, but not yet by enough followers. They may still be confirmed later |
| 17 | logs differ | only for a follower and for one partition: its last record is not the one the leader has there |

After an error the connection can still be used, except when the two sides no longer understand each other:

- After error 1 (malformed request) and error 3 (unsupported version), the broker sends the answer and then hangs up.
- A frame larger than the broker accepts gets no answer at all, only a closed connection. The limit is 32 MiB, or 1 MiB more than `--max-message-bytes` if that is larger.

The broker also hangs up on a client that makes no progress for 60 seconds in the middle of sending a frame or receiving an answer, and on the one with the largest unfinished frame if all clients together fill more than 512 MiB with large frames.

## Worked example

Saving one message with key `k` and value `hello` to partition 0 of the topic `orders`, with timestamp 1700000000000 and correlation id 7.

Request, 50 bytes:

```text
2e 00 00 00                size: 46 bytes follow
01                         version 1
04                         api 4, Produce
07 00 00 00                correlation id 7
06 00 6f 72 64 65 72 73    topic: 6 bytes, "orders"
00 00 00 00                partition 0
01 00 00 00                1 record
00 68 e5 cf 8b 01 00 00      timestamp 1700000000000
01 00 00 00 6b               key: 1 byte, "k"
05 00 00 00 68 65 6c 6c 6f   value: 5 bytes, "hello"
00 00                        0 headers
```

Response, 18 bytes, if the message was given offset 42:

```text
0e 00 00 00                size: 14 bytes follow
07 00 00 00                correlation id 7
00 00                      no error
2a 00 00 00 00 00 00 00    base offset 42
```

The same message as a record, on disk and in a Fetch response, 40 bytes:

```text
20 00 00 00                length: 32 bytes after the checksum
09 e2 17 39                checksum 0x3917e209
2a 00 00 00 00 00 00 00    offset 42
00 68 e5 cf 8b 01 00 00    timestamp 1700000000000
01 00 00 00 6b             key "k"
05 00 00 00 68 65 6c 6c 6f value "hello"
00 00                      0 headers
```

If the topic did not exist, the response would be an error with a message, here "no topic", 20 bytes:

```text
10 00 00 00                size: 16 bytes follow
07 00 00 00                correlation id 7
05 00                      error 5, unknown topic
08 00 6e 6f 20 74 6f 70 69 63   message: 8 bytes, "no topic"
```

These bytes were produced by the project's own encoder and, separately, by a short Python script written from the tables above. Both gave the same result.
