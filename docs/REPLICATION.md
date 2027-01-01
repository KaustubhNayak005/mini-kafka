# Replication: a copy on a second server

One broker has one disk. If that disk dies, every message on it is gone. `fsync` does not help: it only makes sure the message reached that one disk.

The answer is to keep the same log on two or more servers:

- The **leader** is the server that clients talk to.
- A **follower** copies the leader's logs, message by message, with the same offsets. It is a backup, not a second place to read from.

```bash
minikafka-server --data-dir a --port 9092 --wait-for-followers 1     # the leader
minikafka-server --data-dir b --port 9093 --follow 127.0.0.1:9092    # a follower
```

> **There is no automatic failover.** Who is who is fixed on the command line. If the leader dies, no follower takes over by itself; a person has to do that (see [Taking over](#taking-over-by-hand)). Choosing a new leader automatically is called leader election. It is the hardest part of replication, and it is not here.

| To see this in the code | Look at |
|---|---|
| a follower's loop: fetch, save, fetch | `copy_topic` and `take` in [src/broker/follower.cpp](../src/broker/follower.cpp) |
| the confirmed end | `ConfirmedEnd` in [src/broker/follower_progress.cpp](../src/broker/follower_progress.cpp) |
| the producer waits, the consumer stops at the confirmed end | `produce` and `fetch` in [src/broker/broker.cpp](../src/broker/broker.cpp) |
| saving copied records, starting over | `Log::append_copy` and `Log::restart_at` in [src/storage/log.cpp](../src/storage/log.cpp) |

## One rule that everything else follows from

> **The leader saves first. Only then may a follower copy.**

So whatever a follower has, the leader has too, at the same offset (apart from old messages that retention has deleted). The follower is only ever *behind*, never *different*. "Saved" means what `--fsync` says on that server: with `always`, it is on the disk.

## How a message travels

```mermaid
sequenceDiagram
    participant P as Producer
    participant L as Leader
    participant F as Follower
    participant C as Consumer
    F->>L: Fetch from 42 ("I have everything before 42")
    Note over L: nothing there yet: the request waits
    P->>L: Produce
    Note over L: saves it as 42
    L-->>F: message 42
    Note over F: saves it as 42
    F->>L: Fetch from 43 ("I have everything before 43")
    Note over L: a follower has 42, so 42 is confirmed
    L-->>P: saved at 42
    L-->>C: message 42
```

**The follower never sends a separate "got it".** It asks for 43 only after it has saved 42, so the question itself is the receipt. That is why the existing `Fetch` request is enough. Kafka does the same.

## The confirmed end (Kafka: high-water mark)

For each partition, the leader keeps one number: **everything before it is confirmed.** Consumers may read up to there and no further.

`--wait-for-followers N` says how many followers must have a message before it counts. The confirmed end is then the N-th largest follower position. Example: the leader has saved everything before 120, and three followers are at 118, 110 and 95.

| N | Confirmed end | Because |
|---|---|---|
| 0 (default) | 120 | the leader alone is enough |
| 1 | 118 | one follower has everything before 118 |
| 2 | 110 | two followers have everything before 110 |
| 3 | 95 | all three have everything before 95 |

- It never moves backwards while the leader runs, and it is never before the leader's oldest message.
- **Why must consumers wait for it?** Suppose a consumer reads 119 and ships the order. Then the leader's disk dies and the first follower takes over. It has never heard of 119, and will give that number to another message.
- Followers must be allowed to read *past* the confirmed end. Otherwise nothing new would ever be copied, and the end would never move.

## What a producer is told

1. **Fewer than N followers are connected:** refused at once with error 15. Nothing was saved, so trying again is harmless.
2. Otherwise the leader saves the messages and waits until the confirmed end has passed them. Then it answers as usual.
3. **It takes longer than 10 seconds** (`--follower-timeout-ms`): error 16. The messages are in the leader's log and may still be confirmed later. Sending them again can create duplicates, as after a lost answer.

**The waiting must not use up a worker thread.** There are only 4 to 16 by default. If all of them sat waiting for a follower, none would be left to handle the follower's next `Fetch`, which is the very thing they wait for. Everything would stand still until the time is up. So the request is parked in the network thread, like a `Fetch` that finds nothing to read.

One catch: a parked `Fetch` is simply *handled again* when it wakes up. A `Produce` would be saved twice that way. So a request can be parked with a last step of its own, and when it wakes up, only that step is done (`finish` in [src/network/server.h](../src/network/server.h)).

## What the protocol needs for this

`Fetch` has an optional part at the end. Consumers leave it out. ([PROTOCOL.md](PROTOCOL.md#followers) has every byte.)

| Field | Type | |
|---|---|---|
| follower | `u64` | a random number the follower makes up once and keeps in its data folder |
| checksums | list of `u32` | for each position: the checksum of the follower's last record, just before that offset; 0 if its log is empty |

- **Why a fixed number and not the connection?** After a reconnect, the old connection can linger for a while. One follower would then count as two.
- **Why the checksum?** The leader compares it with its own record at that offset. Only if they match does the follower's position count. This notices a log that is *different*, not just shorter.
- **What if there is nothing to compare?** Then the position counts without a comparison. This happens in two cases. If the follower's own retention has emptied its log, it has no record to send a checksum of. And if it asks for exactly the leader's oldest message, the leader no longer has the record before it. That is normal for a new follower (both start at 0) and for one that starts over after retention. This second case cannot confirm anything by mistake: the confirmed end is never before the leader's oldest message, so a position right there does not move it. From the next message on, there is something to compare again.

`ListTopics` can carry the follower's number too. A follower counts as connected as soon as it asks for the topics, even when there are none yet.

The errors that belong to this:

| Code | Name | Meaning |
|---|---|---|
| 14 | not the leader | this server is a follower; the text names its leader |
| 15 | too few followers | nothing was saved |
| 16 | not confirmed in time | saved on the leader, but not by enough followers yet |
| 17 | logs differ | for one partition, in the answer to a follower |

A follower answers `Ping`, `ListTopics`, `DescribeTopic` and `ListOffsets`, so that you can see how far it is. Everything else gets error 14.

## Inside a follower

One thread asks the leader for its topics every half second and creates missing ones with the same settings. If a topic is here already but has other settings, it is not copied, and the follower says so. Each topic gets up to four threads that share its partitions, like the consumers of a group. Each has its own connection and repeats: fetch, save, fetch. It uses the normal client library: to the leader, a follower is just another client.

The records are saved byte for byte as they arrive, after checking each checksum and that the offsets continue without a gap.

## When something goes wrong

| What happens | What the servers do |
|---|---|
| **Follower restarts** | It repairs its log like any broker and asks for what comes after its last good record. If it lost records it had already reported (only possible with `interval` or `never`), it copies them again. |
| **Follower is away** | With N = 0, nothing changes for clients. Otherwise producers get error 15 as soon as fewer than N are connected. |
| **Follower disappears without closing its connection** | The leader notices after about a minute (TCP keep-alive). Until then producers get error 16. |
| **Follower is behind retention**: the leader has already deleted what it needs next | It deletes its own old records for that partition and continues at the leader's oldest message. A log cannot have a gap. It only gives up records that the leader has deleted too. |
| **Follower's log is longer than the leader's, or different** | It stops copying that partition until it is restarted, keeps every byte, and prints what is wrong. The other partitions go on. A person decides, see [below](#longer-or-different-why-the-copy-is-not-simply-cut). Producers that need this follower get error 16. |
| **Leader restarts** | It does not remember how far the followers were, so the confirmed end starts again at its oldest message. Consumers wait, without an error, until N followers have reported, and `ListOffsets` shows the lower end until then. Followers look for the leader twice a second, so this is short. Committed group positions are not touched. |
| **Leader is gone for good** | See [Taking over](#taking-over-by-hand). |

While N is above 0, retention on the leader only deletes confirmed messages.

### Dead letters do not wait

When a message has failed too often, the leader copies it to the dead-letter topic, flushes, and moves the group on. It does so without waiting for a follower, even if none is connected. Readers of the dead-letter topic see the copy once it is confirmed, like any other message.

What if the leader's disk dies before a follower has the copy? Group positions are not copied, so after a takeover the group starts at the oldest message, gets the bad message again, and it ends up in the dead-letter topic once more. This works as long as the new leader still has the original. If a follower was cut off for so long that its own retention deleted the original meanwhile, the message is gone.

### Longer or different: why the copy is not simply cut

Cutting it to match the leader sounds natural, and Kafka does it. But ask how it can happen here. By the rule above, it cannot, unless the **leader lost something**: its disk was replaced, an old backup was restored, or the power failed with `--fsync interval` or `never`. Then the follower may hold the only copy of confirmed messages. Deleting them automatically would destroy exactly what the backup is for. (Or the follower was pointed at the wrong leader. Then deleting is wrong as well.)

The person then has two choices: make the follower the leader, or empty its data folder and let it copy everything again.

## Taking over by hand

1. Make sure the old leader is stopped **and stays stopped**. Two leaders would give the same offsets to different messages, and nothing here prevents that.
2. Start a follower's data folder without `--follow`, and point the clients to it.

**Which follower?** If N is the number of followers, any of them: each has every confirmed message, unless its folder was emptied or it lost records itself and is still catching up. If N is smaller, a confirmed message is on *at least* N of them, but perhaps not on the one you pick.

**Group positions are not copied.** On the new leader every group starts at the oldest message. Nothing is skipped, but a lot is delivered again.

## What it promises

| Setting | A message is confirmed when | What it survives |
|---|---|---|
| N = 0 | the leader has saved it | a killed leader, and with `--fsync always` a power failure too. A follower has most messages, but the last ones can be missing |
| N = 1 or more | N followers have saved it as well | also the complete loss of the leader's disk, if you take over with a follower that has it |

**The price:** with `--fsync always`, waiting for one follower takes about twice as long, 6.9 instead of 3.7 ms for a request with one message. Each request waits for two flushes, one after the other. This was measured with all servers on one laptop; a real network adds its own time. [EVALUATION.md](EVALUATION.md#6-waiting-for-a-follower) has the details.

## Left out

- automatic choice of a new leader, and protection against two leaders
- copying group positions
- reading from followers, and followers of followers
- leaving out a slow follower automatically (Kafka's in-sync replicas): here N stays fixed, and while one of the needed followers catches up, producers wait for it
- remembering the confirmed end across restarts of the leader

Three things to be careful with:

- **Do not copy a follower's data folder to make a second follower.** The copy contains the file `follower.id`, so the leader would count both as one. Start with an empty folder instead.
- **Check the address after `--follow`.** If a follower is pointed at a wrong leader whose *oldest* message is newer than everything the follower has, this looks exactly like "behind retention", and it deletes its own messages for that partition. Otherwise it stops as described above, unless the leader's oldest message happens to be exactly the one it needs next.
- **The connection is not encrypted and has no password,** as for every client. Use it only in a network you trust.

**How sure is the checksum comparison?** It looks at the last record only, and two different records share a checksum about once in 4 billion. If the leader has just deleted that record, a difference in the follower's older records goes unnoticed. Kafka and Raft number each leader's time in office (epoch, term) and compare those, which is exact. They need that because their leaders change. Here the leader is fixed, and the rule above already keeps the logs equal; the checksum is a second lock on the door.

## How it is tested

- **A crash test with two real servers** ([tests/replication_crash_test.cpp](../tests/replication_crash_test.cpp)). They run with N = 1 while producers write and a consumer reads. Leader and follower are killed with `kill -9` at random moments and restarted. Again and again the leader's folder is deleted for good, the follower takes over, and an empty new follower copies everything. Often the follower is frozen just before that, so that the leader takes messages to the grave that nobody else has. Every confirmed message, and every message the consumer has seen, must be at its offset in the end.

  Result of three longer runs: 1,620 kills, and 285 times the leader's folder was deleted. None of the 92,464 confirmed messages and none of the 102,138 messages that a consumer had seen was lost.

- **The rows of the table above** have tests in [tests/replication_test.cpp](../tests/replication_test.cpp), except for the computer that disappears without a word. For the exact order of events, the test plays the follower itself and decides what it reports when. Starting over after retention is also tested with kills in the middle, and with simulated power failures after every single change to a file.
- **The confirmed end** is a small class without files or network, tested with plain numbers and against a simpler version.
- **Can these tests fail?** The code was broken on purpose in 27 places, for example "a consumer sees everything", "sending counts as saved" or "a longer log is simply cut". At least one test noticed each of them. That took two improvements: one test did not check that a waiting producer is woken *at once*, and the crash test missed two mistakes until it also froze the follower.
- All of it also runs with ASan + UBSan and with TSan.
