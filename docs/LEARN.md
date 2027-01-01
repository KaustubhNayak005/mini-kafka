# Learn how mini-kafka works

This guide explains the whole project from zero. No knowledge of Kafka, databases or networking is needed. Each step has one idea, an everyday comparison, and what would go wrong without it.

**How to use it:** read part 1 slowly, a few steps per day. Do the experiments in part 2: seeing it happen is worth more than reading it twice. Then read the code in the order of part 3. Part 4 has questions to test yourself. After that, [HLD-LLD.md](HLD-LLD.md) shows the whole design in pictures and in more detail, and [EVALUATION.md](EVALUATION.md) measures what each decision brings.

There is also a short animation, [message-life.html](message-life.html). Open it in a browser. It shows a simplified record (only a length and the message). The real one has a checksum, a number, a time and more, as you will see in steps 4 and 5.

## Part 1: The ideas

Our comparison all the way through is a **pizza shop**. Customers bring orders. Cooks make the pizzas.

### 1. Why does a message broker exist?

A cashier could walk to a cook with every order. But if the cook is busy, the cashier has to stand there and wait. If the cook is ill, the order is lost.

So the cashier writes the order in a book, and the cook reads the book when there is time. Now the two do not have to wait for each other.

A **message broker** is that book for programs. A **message** is one entry, such as "order 17: two cheese pizzas". The program that writes messages is the **producer**. The program that reads them is the **consumer**.

*Without it:* a slow or crashed program stops every program that talks to it.

### 2. Only write at the end

The order book has one rule: new orders go at the end. Nobody inserts, changes or erases anything.

A file used like this is called an **append-only log**. ("Append" means "add at the end".)

*Without it:* changing things in the middle is slow, and a crash in the middle of a change can ruin orders that were already safe.

*Code:* `src/storage/log.cpp`, `Log::append`

### 3. Every message has a number

The first order is number 0, the next is 1, then 2, and so on. This number is the **offset**.

A cook only has to remember one thing: "I am at number 57." Two cooks can read the same book at different speeds, each with their own number. Reading does not remove anything.

*Without it:* the broker would have to remember for every message who has already read it.

### 4. Where does one message end?

A file is only a long row of bytes. (A **byte** is a number from 0 to 255; one letter is usually one byte.) If you save `hi` and then `kafka`, the file contains `hikafka`. Where does the first message end?

So we write the **length** first: "2 bytes follow: hi. 5 bytes follow: kafka." The reader takes the length, then exactly that many bytes, and stands at the start of the next message.

The length and everything that belongs to one message together are called a **record**.

*Without it:* you could save messages but never separate them again.

*Code:* `src/storage/record.h` shows the full layout in a comment.

### 5. Has anything changed?

Disks sometimes make mistakes. One wrong bit can turn `hello` into `jello`, and nobody would notice.

At the end of a long receipt there is a total. If somebody changes a price, the total no longer fits. A **checksum** is such a total for bytes. We compute it when we save and again when we read. If the two differ, the record is damaged. Ours is called **CRC32C**; real Kafka uses the same one.

*Without it:* damaged messages would be handed out as if they were fine. That is worse than an error.

*Code:* `src/common/crc32c.cpp`, `check_record` in `src/storage/record.cpp`

### 6. What if the power goes off while we are writing?

The cashier writes "two cheese piz" and the lights go out. The last line is half an order.

When the broker starts again, it reads the records from the beginning and checks each one. At the first bad or incomplete one, it cuts the file off. This is **recovery**. Everything before the cut is fine. The half order was never confirmed to the customer, so nothing that we promised is lost.

*Without it:* new messages would be written after the half one, and everything from there on would be unreadable.

*Code:* `Segment::recover` in `src/storage/segment.cpp`

### 7. Many small books instead of a huge one

When a book is full, the shop starts a new one. Old books can be thrown away as a whole.

Each file is called a **segment**. Its name is the number of its first message. Only the newest is written to.

*Without it:* you could not delete old messages without rewriting the file, and recovery would have to read everything instead of only the last file.

### 8. Finding message 5,000 quickly

You could read from page one and count. Or you could use the index at the back of the book: "order 4,980 is on page 212." Go there and read on for a moment.

Our **index** has an entry about every 4 KB. It is **sparse**: not every message is in it, just enough of them to land close by.

*Without it:* a consumer that starts at a late message would have to wait while the broker reads the whole file.

*Code:* `Segment::index_floor` (jump close), `Segment::find_position` (walk the rest)

### 9. "Saved" has two meanings

When a program writes to a file, Linux says "done" at once. But the data is only in memory. Linux writes it to the disk later, because that is faster.

It is like putting a letter in the post box at home and saying "it is sent". It will be, unless the house burns down first.

**fsync** means: "take it to the post office now, and tell me when it is there." It is slow but safe.

- If only the *broker* crashes, Linux still has the data and writes it. Nothing is lost.
- If the *power* fails, everything that was only in memory is gone.

So you can choose: `--fsync always` (safe, slower), `interval` (a small risk, faster) or `never` (Linux decides).

*Without it:* you would tell customers "your order is safe" when it is not.

### 10. Sharing one trip to the post office

If ten people each walk to the post office with one letter, that is ten trips. If one person takes all ten letters, it is one trip.

While one fsync is running, other messages arrive and wait. The next fsync takes all of them together. This is **group commit**. The more there is to do, the more it helps.

*Without it:* the safe mode would be painfully slow with many producers.

*Code:* `Log::sync_through` in `src/storage/log.cpp`

### 11. Topics and partitions

A **topic** is a named book: `orders`, `payments`, `emails`.

One book can only be used by one cook at a time. So a topic can be split into several **partitions**, for example three order books. Three cooks can now work at once.

But then who gets which order? If a customer orders and then cancels, the two messages must stay in the right order. So a message can have a **key**, such as the customer's name. The same key always goes into the same partition, and inside a partition the order is always kept.

*Without it:* you would have to choose between "in order" and "fast". This gives you both where it matters.

*Code:* `src/broker/topic_manager.cpp`, `client/producer.cpp`

### 12. Talking over the network

Programs talk to the broker over **TCP**, the connection type that also carries web pages. TCP delivers all bytes in the right order, but it does not keep pieces together: you send two messages, and they may arrive as one lump or in five crumbs.

This is the problem of step 4 again, with the same solution: write the length first. Such a package is a **frame**. The agreement on what is inside is the **protocol**.

*Without it:* the broker could not tell where one request ends and the next begins.

*Code:* `src/protocol/messages.h`; all bytes are described in [PROTOCOL.md](PROTOCOL.md)

### 13. One waiter, many tables

One waiter per table would be expensive: most guests are just eating. A good waiter watches the whole room and goes where a hand is raised.

**epoll** is the Linux function for this: "here are 5,000 connections; wake me when one of them has something." One thread looks after all of them. (A **thread** is one worker inside a program.) This is called an **event loop**.

*Without it:* thousands of connections would need thousands of threads, most of them doing nothing.

*Code:* `Server::run` in `src/network/server.cpp`

### 14. The waiter does not cook

If the waiter stood at the oven for ten minutes, all the other tables would wait. So the waiter passes the order to the kitchen and goes on.

Here, reading and writing files is the kitchen work. A few **worker threads** do it. When one is finished, it puts the answer in a tray and rings a bell (an **eventfd**), and the waiter carries it out.

*Without it:* one slow fsync would freeze every connection.

*Code:* `src/network/worker_pool.cpp`

### 15. "Call me when there is something"

A consumer that has read everything could ask again a thousand times per second: "Anything new? Anything new?" That is annoying and wasteful.

Instead it says: "If there is nothing, wait up to half a second and answer as soon as something comes." This is **long polling**.

There is a trap. You look in the letter box: empty. You turn round to sit down, and in that very moment a letter arrives. You did not see it, and you now wait for nothing. The solution: sit down first, then look *once more*.

*Without it:* messages would arrive late, or the computer would be busy doing nothing.

*Code:* `Server::check_waiting` and the comment in `Server::collect_finished`

### 16. Straight from the shelf to the customer

Normally a program that sends a file first copies it into its own memory and then copies it again to the network. **sendfile** tells Linux: "send this part of that file to that connection." The data never goes through our program.

It works because the bytes on the disk are exactly the bytes we want to send.

*Without it:* everything still works, with more copying.

*Code:* `Server::send_output`

### 17. Who has got how far?

Several consumers working together are a **consumer group**. The broker writes down for each group: "partition 0: up to 57. Partition 1: up to 12." Saving this number is called a **commit**.

If a cook goes home and comes back the next day, the cook asks: "Where was I?" and carries on.

Our groups are simple: every consumer says "I am number 1 of 3" and gets a fixed share of the partitions.

*Without it:* after every restart, a consumer would start from the beginning or miss something.

*Code:* `src/broker/group_coordinator.cpp`, `src/broker/offset_store.cpp`

### 18. At least once

A cook makes a pizza, and before ticking it off, faints. The next cook sees no tick and makes the pizza again. Now there are two.

You could tick first and cook afterwards. But then a fainting cook means *no* pizza.

We prefer two pizzas to none. That is **at-least-once delivery**: nothing gets lost, but something can come twice. So a consumer should be built in such a way that a repeat does no harm. (The word for this is **idempotent**: doing it twice is the same as doing it once.)

### 19. When a message always fails

An order says "one pizza with ~#!?%". No cook can make it. If the cook tries for ever, all the other orders wait. If the cook throws it away, nobody ever finds out.

So: try again after 1 second, then 2, then 4. After five tries, put it in a special box for a person to look at. The box is the **dead-letter topic**, and is called `orders.dlq`. Then carry on with the next order.

*Without it:* one bad message can stop a whole system.

*Code:* `client/consumer.cpp` (try again), `src/broker/group_coordinator.cpp` (count, and put it in the box)

### 20. When too much comes in

If guests order faster than the kitchen can cook, a waiter who keeps taking orders ends up with a mountain of paper. Better to say: "One moment, please."

The broker stops reading from a connection while it still has work from it. TCP then slows the sender down by itself. This is **backpressure**.

*Without it:* one fast producer could fill the memory until the broker crashes.

*Code:* `Server::input_limit`

### 21. Throwing old books away

A disk is not endless. **Retention** is the rule for deleting: "keep the last 10 GB" or "keep one week". It always removes whole segments, the oldest first.

*Without it:* the disk fills up, and then nothing works any more.

*Code:* `Log::enforce_retention`

### 22. A second book in another house

All the care so far protects one book on one shelf. If the shop burns down, the book is gone.

So a second person in another house keeps a copy. They ask: "What is order 42?", write it down, and then ask: "What is order 43?" By asking for 43 they also say: "I have written down 42." Nobody has to say that separately.

The shop with the real book is the **leader**, the person with the copy is a **follower**, and the whole idea is called **replication**. There can be several followers.

Now there is a choice. When the cashier says "your order is safe", is it enough that it is in the shop's book? Or should the copy have it as well? Waiting for the copy takes longer, but then even a fire loses nothing that was promised. The setting is `--wait-for-followers`: 0 means do not wait, 1 means wait until one copy has it.

If we wait, the cooks have to wait too. Imagine a cook starts on order 42 before the copy has it, and then the shop burns down. The copy ends at 41, and the next customer gets number 42. Now there are two different orders with the same number.

And if the shop really burns down? Then somebody has to decide: "From today, the copy is the real book." In our project **a person** has to do this. Doing it automatically is hard: from the outside, a shop that burned down looks the same as a shop whose telephone is broken. If the copy opened while the old shop was still working, there would be two real books.

*Without it:* one broken disk, and every message is gone.

*Code:* `copy_topic` and `take` in `src/broker/follower.cpp`, `ConfirmedEnd` in `src/broker/follower_progress.cpp`. [REPLICATION.md](REPLICATION.md) has the whole story.

## Part 2: Experiments

Build first (see [CONTRIBUTING.md](../CONTRIBUTING.md)). Then open two terminals in the project folder and run this in both, so that you can type the program names directly:

```bash
export PATH="$PWD/build/release:$PATH"
```

Start the broker in terminal 1 and leave it running:

```bash
minikafka-server --data-dir /tmp/learn
```

### Experiment 1: Send and read (steps 1 to 4)

In terminal 2:

```bash
minikafka topic create pizza
printf 'hello\nhi\nkafka\n' | minikafka produce pizza
minikafka consume pizza --from-beginning --exit-when-idle 500 --details
```

You see the three messages with their offsets 0, 1 and 2. Run the last line again: they are still there. Reading removes nothing.

### Experiment 2: Look inside the file (steps 4 and 5)

```bash
hexdump -C /tmp/learn/topics/pizza/0/00000000000000000000.log
```

On the right you can read `hello`, `hi` and `kafka`. On the left is every byte as a two-digit number in base 16. The file starts with `1f 00 00 00`: `1f` is 31, so 31 bytes follow after the checksum. The next four bytes are the checksum. Shortly before `68 65 6c 6c 6f` (hello) you find `05 00 00 00`, the length of `hello`.

The same file, unpacked for people:

```bash
minikafka inspect /tmp/learn/topics/pizza/0/00000000000000000000.log
```

### Experiment 3: Kill the broker (step 9)

```bash
pkill -9 -f minikafka-server
```

`-9` means: end it at once, with no chance to tidy up. Start it again in terminal 1 and read the messages again. All of them are there.

### Experiment 4: Half a message (step 6)

Stop the broker with Ctrl-C. Cut the last 3 bytes off the file, as if the power had failed in the middle of writing:

```bash
truncate -s -3 /tmp/learn/topics/pizza/0/00000000000000000000.log
```

Start the broker again. It says:

```text
recovered pizza/0: cut off 36 bytes of an unfinished write
```

Read the topic: `hello` and `hi` are fine, `kafka` is gone. Send another message, and it gets offset 2, the number that has become free.

### Experiment 5: hello becomes jello (step 5)

Stop the broker. Change a single letter in the file and look at it:

```bash
file=/tmp/learn/topics/pizza/0/00000000000000000000.log
printf j | dd of=$file bs=1 seek=32 conv=notrunc status=none
hexdump -C $file | head -3
minikafka inspect $file
```

The file now says `jello`, but `inspect` answers "damaged at byte 0". The checksum has noticed it.

Start the broker. It warns you that the partition was damaged and cuts the file at the damaged message, so the topic is now empty. But look into the folder:

```bash
ls /tmp/learn/topics/pizza/0
```

There is a `.damaged` file. Good messages came after the bad one, so the broker kept a copy of what it cut off.

**Question:** why did experiment 4 not leave such a file?

### Experiment 6: Two partitions and a group (steps 11 and 17)

```bash
minikafka topic create orders --partitions 2
seq 10 | minikafka produce orders
minikafka consume orders --group kitchen --max-messages 4
minikafka group describe kitchen orders
```

You get 1, 3, 5, 7. The messages have no key, so they were dealt out in turn: the odd ones went to partition 0. `LAG` is the number of messages still waiting.

```bash
minikafka consume orders --group kitchen --exit-when-idle 500
```

This continues with 9 and then the even numbers. The group remembered its place.

Now with keys. The part before the colon is the key:

```bash
printf 'anna:order\nben:order\nanna:cancel\nben:pay\n' | minikafka produce orders --key-separator :
minikafka consume orders --group kitchen --exit-when-idle 500 --details
```

Everything about anna is in one partition and in the right order. So is everything about ben.

### Experiment 7: A message that always fails (step 19)

```bash
minikafka topic create jobs --max-attempts 3 --retry-backoff-ms 500
printf 'good\nbad\nalso good\n' | minikafka produce jobs
minikafka consume jobs --group g --fail-if-contains bad --exit-when-idle 2500
```

`bad` is tried three times with growing pauses, then it is moved away, and `also good` gets its turn. Look into the box:

```bash
minikafka consume jobs.dlq --from-beginning --exit-when-idle 500 --details
```

The headers tell you where the message came from and why it failed.

### Experiment 8: What does safety cost? (steps 9 and 10)

One producer sends 2,000 messages, one at a time, and waits for each answer. Then sixteen producers share the same work:

```bash
minikafka-bench --messages 2000 --batch 1 --partitions 1 --producers 1
minikafka-bench --messages 2000 --batch 1 --partitions 1 --producers 16
```

Compare the two `produce` lines. In one test on a laptop, sixteen producers together were about six times as fast as one. That is group commit: they share the trips to the disk.

Now stop the broker, start it with `--fsync never` added, and run both again. Everything is much faster. The difference is the price of "really on the disk".

Stop this broker with Ctrl-C.

### Experiment 9: Lose a whole disk (step 22)

This needs two brokers. In terminal 1, start a leader that waits for one follower:

```bash
minikafka-server --data-dir /tmp/learn-a --port 9092 --wait-for-followers 1
```

In terminal 2, try to save something:

```bash
minikafka topic create safe
echo 'first' | minikafka produce safe
```

The leader refuses: "nothing was saved: 1 follower(s) must have each message, but 0 are connected". It will not promise something that it cannot keep. So start a follower in a **third** terminal (run the `export` line there first):

```bash
minikafka-server --data-dir /tmp/learn-b --port 9093 --follow 127.0.0.1:9092
```

In terminal 2 again:

```bash
printf 'one\ntwo\nthree\n' | minikafka produce safe
echo 'x' | minikafka --port 9093 produce safe
```

The first line works now. The second one is refused: a follower only keeps a copy.

Now the disaster. Stop **both** brokers with Ctrl-C, and delete everything that the leader had:

```bash
rm -r /tmp/learn-a
```

Start the follower again in terminal 3, but without `--follow`, and with the leader's port. From now on it is the real one:

```bash
minikafka-server --data-dir /tmp/learn-b --port 9092
```

```bash
minikafka consume safe --from-beginning --exit-when-idle 500 --details
```

All three messages are there, with the same offsets.

**Question:** what could have happened without `--wait-for-followers 1`?

### Tidy up

Stop the brokers with Ctrl-C and remove their folders:

```bash
rm -r /tmp/learn /tmp/learn-b
```

## Part 3: Reading the code

Read in this order. Each file only needs the ones before it. The tests next to them are the best examples of how something is used.

| | File | Look for | Test |
|---|---|---|---|
| 1 | `src/common/bytes.h` | how numbers become bytes, and how a reader never runs past the end | `common_test.cpp` |
| 2 | `src/common/crc32c.cpp` | start with `crc32c_portable`; skip the table at first | `common_test.cpp` |
| 3 | `src/storage/record.h`, `record.cpp` | one record: pack, check, unpack | `record_test.cpp` |
| 4 | `src/storage/segment.h`, `segment.cpp` | `append`, then `recover`, then `find_position` | `log_test.cpp` |
| 5 | `src/storage/log.h`, `log.cpp` | `append`, `sync_through`, `read` | `log_test.cpp` |
| 6 | `src/protocol/messages.h` | what can be asked | `protocol_test.cpp` |
| 7 | `src/network/worker_pool.cpp` | the smallest use of threads: a queue, a lock, a condition variable | |
| 8 | `src/network/server.cpp` | `run`, then follow one request: `receive`, `start_next`, `dispatch`, `collect_finished`, `send_output` | `server_test.cpp` |
| 9 | `src/broker/topic_manager.cpp` | topics as folders | `topic_manager_test.cpp` |
| 10 | `src/broker/offset_store.cpp`, `group_coordinator.cpp` | who is where; retries | `group_coordinator_test.cpp` |
| 11 | `src/broker/broker.cpp` | everything put together | `broker_test.cpp` |
| 12 | `client/producer.cpp`, `client/consumer.cpp` | the other side | `client_test.cpp` |
| 13 | `src/broker/follower_progress.cpp`, `follower.cpp` | how far everybody has it; the loop fetch, save, fetch | `follower_progress_test.cpp`, `replication_test.cpp` |
| 14 | `tests/crash_test.cpp`, `tests/power_failure_test.cpp`, `tests/replication_crash_test.cpp` | how to prove a promise | |

**A good exercise:** choose one function, such as `check_record`. Read its test, delete the function's body, and write it again yourself until the tests pass. You will remember it far better than after reading it five times. `git restore <file>` brings the original back.

## Part 4: Questions you may get in an interview

Cover the answers and try first.

**What happens between "the producer sends" and "the producer gets an answer"?**
A frame arrives, a worker decodes it, the partition gives the records their offsets and writes them to the end of the active file, waits for fsync if asked to, and the answer goes out.

**How do you know that no confirmed message is lost?**
The answer is sent only after the write, and in the safe mode after the fsync. Recovery only removes records that are incomplete or damaged. A test kills the real server at random moments and checks every confirmed message. Another test simulates power failures: it builds the disks that one could leave behind and starts the log on each.

**Why must a consumer not see a message before it is on the disk?**
It could act on it. After a power failure the message would be gone, and a different one would get the same offset.

**Why is a failed fsync not simply tried again?**
Linux may throw the data away after the error and then report success. The second "success" would be a lie.

**Why does the index not need a checksum?**
It can be rebuilt from the log. Every record found through it contains its own offset, so a wrong entry is noticed.

**Why epoll and also threads?**
epoll is good at waiting for many connections. It does not help with files, because a slow disk simply blocks. The threads take that part.

**Can a message be delivered twice?**
Yes, in two ways: the producer sends it again because the answer was lost, or the consumer dies before it commits. Exactly-once would need numbered producers and transactions.

**In which order are the dead letter and the commit written, and why?**
First the dead letter, flushed to disk, then the commit. A crash in between gives a duplicate. The other way round it would give a loss.

**What happens if the leader's disk breaks?**
With `--wait-for-followers 1` or more, every confirmed message is on a follower too, at the same offset. A person starts that follower without `--follow`, and it is the new leader. Without waiting, the last messages can be missing.

**How does the leader know what a follower has saved?**
From its next question. A follower asks for offset 43 only after it has saved everything before 43.

**Why does nothing take over automatically?**
From the outside, a dead leader and a broken cable look the same. If a follower took over while the old leader was still working, both would give the same offsets to different messages. Avoiding that needs a majority of servers that agree, as in Raft. I left it out on purpose.

**What would you improve first?**
Automatic assignment in groups, so that the others take over when a consumer fails. Then numbered producers, to avoid duplicates from retries.

**What was the hardest bug?**
Have your own answer ready. A real one from this project: when a client hung up while its request was parked, the network loop kept that request's deadline. As soon as it had passed, the loop ran without a pause and used a whole processor core. The test is called `ClientLeavingWhileWaitingDoesNotLeaveTheServerSpinning`.
