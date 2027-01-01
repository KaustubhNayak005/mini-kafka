# Replication: the design

> **Status: a plan.** Nothing in this file is built yet. Every "will" turns into "does" only when there is a test for it.

## The problem

Today there is one broker with one disk. If that disk dies, every message on it is gone. `fsync` does not help: it only makes sure the message reached that one disk.

The answer is to keep the same log on two or more servers:

- The **leader** is the server that clients talk to. It works as it does today.
- A **follower** copies the leader's logs, message by message, with the same offsets. It is a backup, not a second place to read from.

Who is who is **fixed on the command line**. If the leader dies, no follower takes over by itself; a person has to do that (see [Taking over](#taking-over-by-hand)). Choosing a new leader automatically is called leader election. It is the hardest part of replication and is not in this version.

```bash
minikafka-server --data-dir a --port 9092 --wait-for-followers 1     # the leader
minikafka-server --data-dir b --port 9093 --follow 127.0.0.1:9092    # a follower
```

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
| 0 (default) | 120 | the leader alone is enough, as today |
| 1 | 118 | one follower has everything before 118 |
| 2 | 110 | two followers have everything before 110 |
| 3 | 95 | all three have everything before 95 |

- It never moves backwards while the leader runs, and it is never before the leader's oldest message.
- **Why must consumers wait for it?** Suppose a consumer reads 119 and ships the order. Then the leader's disk dies and the first follower takes over. It has never heard of 119, and will give that number to another message.
- Followers must be allowed to read *past* the confirmed end. Otherwise nothing new would ever be copied, and the end would never move.

## What a producer is told

1. **Fewer than N followers are connected:** refused at once with error 15. Nothing was saved, so trying again is harmless.
2. Otherwise the leader saves the messages and waits until the confirmed end has passed them. Then it answers as usual.
3. **It takes longer than 10 seconds** (`--follower-timeout-ms`): error 16. The messages are in the leader's log and may still be confirmed later. Sending them again can create duplicates, as with a lost answer today.

**The waiting must not use up a worker thread.** There are only 4 to 16 by default. If all of them sat waiting for a follower, none would be left to handle the follower's next `Fetch`, which is the very thing they wait for. Everything would stand still until the time is up. So the request is parked in the network thread, like a `Fetch` that finds nothing to read.

One catch: today a parked request is simply *handled again* when it wakes up. For a `Fetch` that is fine. A `Produce` would be saved twice. So a parked request gets a second option: "when you wake up, only do this last step".

## Protocol changes

`Fetch` gets an optional part at the end. Consumers leave it out, so existing clients keep working.

| Field | Type | |
|---|---|---|
| follower | `u64` | a random number the follower makes up once and keeps in its data folder |
| checksums | list of `u32` | for each position: the checksum of the follower's last record, just before that offset; 0 if its log is empty |

- **Why a fixed number and not the connection?** After a reconnect, the old connection can linger for a while. One follower would then count as two.
- **Why the checksum?** The leader compares it with its own record at that offset. Only if they match does the follower's position count. This notices a log that is *different*, not just shorter.
- **What if there is nothing to compare?** If the follower asks for exactly the leader's oldest message, the leader no longer has the record before it. This is normal for a new follower (both start at 0) and for one that starts over after retention. The position then counts without a comparison. That cannot confirm anything by mistake: the confirmed end is never before the leader's oldest message, so a position right there does not move it. From the next message on, there is something to compare again.

New errors:

| Code | Name | Meaning |
|---|---|---|
| 14 | not the leader | this server is a follower; the text names its leader |
| 15 | too few followers | nothing was saved |
| 16 | not confirmed in time | saved on the leader, but not by enough followers yet |
| 17 | logs differ | for one partition, in the answer to a follower |

A follower answers `Ping`, `ListTopics`, `DescribeTopic` and `ListOffsets`, so that you can see how far it is. Everything else gets error 14.

## Inside a follower

One thread asks the leader for its topics every half second and creates missing ones with the same settings. Each topic then gets a thread with its own connection that repeats three steps: fetch, save, fetch. It uses the normal client library: to the leader, a follower is just another client.

The records are saved byte for byte as they arrive, after checking each checksum and that the offsets continue without a gap.

## When something goes wrong

| What happens | What the servers do |
|---|---|
| **Follower restarts** | It repairs its log like any broker and asks for what comes after its last good record. If it lost records it had already reported (only possible with `interval` or `never`), it copies them again. |
| **Follower is away** | With N = 0, nothing changes for clients. Otherwise producers get error 15 as soon as fewer than N are connected. |
| **Follower disappears without closing its connection** | The leader notices after about a minute (TCP keep-alive). Until then producers get error 16. |
| **Follower is behind retention**: the leader has already deleted what it needs next | It deletes its own old records for that partition and continues at the leader's oldest message. A log cannot have a gap. It only gives up records that the leader has deleted too. |
| **Follower's log is longer than the leader's, or different** | It stops copying that partition, keeps every byte, and prints what is wrong. A person decides. See below. |
| **Leader restarts** | It does not remember how far the followers were, so the confirmed end starts again at its oldest message. Consumers wait, without an error, until N followers have reported. Committed group positions are not touched. |
| **Leader is gone for good** | See [Taking over](#taking-over-by-hand). |

While N is above 0, retention on the leader only deletes confirmed messages.

### Dead letters do not wait

When a message has failed too often, the leader copies it to the dead-letter topic, flushes, and moves the group on. It will do so without waiting for a follower, even if none is connected. Readers of the dead-letter topic see the copy once it is confirmed, like any other message.

What if the leader's disk dies before a follower has the copy? Group positions are not copied, so after a takeover the group starts at the oldest message, gets the bad message again, and it ends up in the dead-letter topic once more. This works as long as the new leader still has the original. If a follower was cut off for so long that its own retention deleted the original meanwhile, the message is gone.

### Why a longer log is not simply cut

Cutting it to match the leader sounds natural, and Kafka does it. But ask how it can happen here. By the rule above, it cannot, unless the **leader lost something**: its disk was replaced, an old backup was restored, or the power failed with `--fsync interval` or `never`. Then the follower may hold the only copy of confirmed messages. Deleting them automatically would destroy exactly what the backup is for. (Or the follower was pointed at the wrong leader. Then deleting is wrong as well.)

The person then has two choices: make the follower the leader, or empty its data folder and let it copy everything again.

## Taking over by hand

1. Make sure the old leader is stopped **and stays stopped**. Two leaders would give the same offsets to different messages, and nothing here prevents that.
2. Start a follower's data folder without `--follow`, and point the clients to it.

**Which follower?** If N is the number of followers, any of them: each has every confirmed message, unless its folder was emptied or it lost records itself and is still catching up. If N is smaller, a confirmed message is on *at least* N of them, but perhaps not on the one you pick.

**Group positions are not copied.** On the new leader every group starts at the oldest message. Nothing is skipped, but a lot is delivered again.

## What it will promise

| Setting | A message is confirmed when | What it survives |
|---|---|---|
| N = 0 | the leader has saved it | the same as today. A follower has most messages, but the last ones can be missing |
| N = 1 or more | N followers have saved it as well | also the complete loss of the leader's disk, if you take over with a follower that has it |

It costs time: each message now waits for a second flush and two trips over the network, one after the other. The experiment will show how much.

## Left out

- automatic choice of a new leader, and protection against two leaders
- copying group positions
- reading from followers, and followers of followers
- leaving out a slow follower automatically (Kafka's in-sync replicas): here N stays fixed, and while one of the needed followers catches up, producers wait for it
- remembering the confirmed end across restarts of the leader

**How sure is the checksum comparison?** It looks at the last record only, and two different records share a checksum about once in 4 billion. If the leader has just deleted that record, a difference in the follower's older records goes unnoticed. Kafka and Raft number each leader's time in office (epoch, term) and compare those, which is exact. They need that because their leaders change. Here the leader is fixed, and the rule above already keeps the logs equal; the checksum is a second lock on the door.

## How it will be tested

- **Crash test:** the real servers run with N = 1 while producers write and a consumer reads. Leader and follower are killed at random moments and restarted. At the end the leader's folder is taken away and the follower takes over. Every confirmed message, and every message the consumer has seen, must be there at the same offset.
- **Each row of the table above** gets its own test, including a kill in the middle of "delete the old records and continue".
- **A dead letter that no follower has copied:** take over, and check that the group gets the original message again.
- **The confirmed end** is a small class without files or network, tested with plain numbers.
- All of it in release, with ASan+UBSan and with TSan.

**The experiment:** producers with `--fsync always`, first without a follower, then with one that is not waited for, then with N = 1 and N = 2. Messages per second and time per message, for single messages and for batches. All servers will share one laptop and one disk, so the numbers will show the cost of waiting, not the speed of a real network.

## The steps

Each step ends with green tests and something you can explain.

| | Step | The part worth writing yourself |
|---|---|---|
| 1 | The log can save copied records with their given offsets | the checks before saving |
| 2 | The protocol: who is asking, the checksum, the new errors | |
| 3 | `--follow`: a follower copies everything, nobody waits for it yet | the loop: fetch, save, fetch |
| 4 | The confirmed end, and consumers stop there | the N-th largest position |
| 5 | `--wait-for-followers`: the producer's answer waits | |
| 6 | Behind retention, longer, different | the decision: continue, start over or stop |
| 7 | The crash test with two servers | |
| 8 | The experiment | your prediction before we measure |
| 9 | The other documents: README, ARCHITECTURE, PROTOCOL, HLD-LLD, LEARN | explaining each picture aloud |

One word needs care in step 9: HLD-LLD.md calls the thread that flushes for the others "leader" and those who wait "followers". That has nothing to do with this, so those threads will get other names.
