# Learn how mini-kafka works

This guide explains the whole project from zero. No knowledge of Kafka, databases or networking is needed. Each step has one idea, an everyday comparison, and what would go wrong without it.

**How to use it:** read part 1 slowly, a few steps per day. Do the experiments in part 2: seeing it happen is worth more than reading it twice. Then read the code in the order of part 3. Part 4 has questions to test yourself.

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
