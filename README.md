# mini-kafka

A small, Kafka-like distributed log I'm building in Java to learn how Kafka works under the hood.

**Phase 1** follows [build-your-own-kafka](https://github.com/buildthingsuseful/build-your-own-kafka)
and its [companion article](https://medium.com/@buildthingsuseful/building-your-own-kafka-like-system-from-scratch-a-step-by-step-guide-d3c5f0a303c0).
**Phase 2 and later** fix the shortcuts that guide takes and add features real Kafka has.
One deliberate change from the start: the guide uses ZooKeeper, but mini-kafka uses a **KRaft-style**
Raft metadata quorum instead, as Kafka has since 3.x.

---

## What it does

- **Brokers** store topics split into **partitions**. Each partition is an append-only log on disk.
- **Producers** send messages to the partition leader. **Consumers** fetch messages by offset.
- A **KRaft-style controller quorum** (Raft) handles broker membership, controller election and topic metadata. No ZooKeeper.
- **Replication**: the leader pushes each new message to its follower brokers.

```
     ┌──────────────────────────────────────┐
     │ Controller quorum (Raft)             │  metadata log: brokers, topics,
     │  ctrl 1 (leader)   ctrl 2   ctrl 3   │  partitions, leaders
     └──────────────────┬───────────────────┘
      ┌─────────────────┼─────────────────┐
 ┌────▼───┐        ┌────▼───┐        ┌────▼───┐
 │Broker 1│        │Broker 2│        │Broker 3│   register, heartbeat,
 │        │        │        │        │        │   fetch metadata log
 └────▲───┘        └────▲───┘        └────────┘
      │ produce   │ fetch
 ┌────┴───┐  ┌────┴───┐
 │Producer│  │Consumer│
 └────────┘  └────────┘
```

On-disk layout for each partition: `data/<brokerId>/<topic>/<partition>/<baseOffset>.log` + `.index`.

## Project layout (target)

```
src/main/java/com/minikafka/
  common/
    protocol/   Protocol (wire format, framing)
    model/      BrokerInfo, TopicMetadata, PartitionMetadata, *Result
  broker/       Broker, Partition (log + index)
  controller/   Raft quorum, metadata log, broker registration
  client/       Client (metadata + routing), Producer, Consumer
src/test/java/...  unit + integration tests
```

## Requirements

- Java 21 (the guide targets 11; anything 11 or newer works)
- Maven 3.9+
- No external services: the metadata quorum runs inside mini-kafka itself

## Build & run

```shell
mvn clean package

# Three nodes, each in its own terminal. Each one runs a broker and a controller
# (KRaft "combined" mode). The last argument lists the controller quorum voters.
# The exact CLI is still to be decided: see docs/plans/02-kraft-metadata.md.
java -cp target/mini-kafka-1.0-SNAPSHOT.jar com.minikafka.broker.Broker 1 localhost 9091 1@localhost:9191,2@localhost:9192,3@localhost:9193
java -cp target/mini-kafka-1.0-SNAPSHOT.jar com.minikafka.broker.Broker 2 localhost 9092 1@localhost:9191,2@localhost:9192,3@localhost:9193
java -cp target/mini-kafka-1.0-SNAPSHOT.jar com.minikafka.broker.Broker 3 localhost 9093 1@localhost:9191,2@localhost:9192,3@localhost:9193

# Produce and consume
java -cp target/mini-kafka-1.0-SNAPSHOT.jar com.minikafka.client.Producer localhost 9091 test-topic
java -cp target/mini-kafka-1.0-SNAPSHOT.jar com.minikafka.client.Consumer localhost 9091 test-topic 0
```

---

## Roadmap

### Phase 1: Follow the guide
- [ ] Project setup (Maven, jar packaging, shade plugin)
- [ ] Wire protocol (`Protocol`): see [docs/plans/01-protocol.md](docs/plans/01-protocol.md)
- [ ] KRaft-style metadata quorum instead of the guide's ZooKeeper: see [docs/plans/02-kraft-metadata.md](docs/plans/02-kraft-metadata.md)
- [ ] Storage layer (`Partition`: segments, `.log` + `.index`)
- [ ] Broker (accept loop, produce/fetch/metadata/create-topic, controller election, replication)
- [ ] Client library, Producer, Consumer
- [ ] Manual 3-broker test

### Phase 2: Make it correct
Bugs and shortcuts in the guide's code (see [Notes on the guide](#notes-on-the-guide)):
- [ ] **Length-prefixed framing.** Every request and response starts with a 4-byte size. Loop on `read()` until the whole frame has arrived.
- [ ] Encode strings as UTF-8 and use the encoded *byte* length, not `String.length()`
- [ ] Fix multi-segment reads in `Partition.readMessages`
- [ ] Rebuild or truncate a corrupt log tail on startup (CRC per record)
- [ ] Followers write at the offset the leader sends, and reject gaps
- [ ] Reassign partitions properly when a broker dies (choose the new leader from the replicas)
- [ ] JUnit tests: log, protocol round-trips, and a multi-node integration test

### Phase 3: Real Kafka concepts
- [ ] **acks = 0 / 1 / all**, the **ISR** (in-sync replicas) and the **high watermark**
- [ ] **Pull-based replication**: followers fetch from the leader, as Kafka does
- [ ] **Leader epochs** and log truncation after a leader changes
- [ ] **Record batches** with keys, headers, timestamps and a CRC
- [ ] **Key-based partitioning** (murmur2 hash) and per-key ordering
- [ ] **Producer batching** (`linger.ms`, `batch.size`) and retries
- [ ] **Sparse offset index**, a time index and `mmap`
- [ ] **Zero-copy fetch** with `FileChannel.transferTo`
- [ ] **Retention** (by time and by size) and **log compaction**
- [ ] **Consumer groups**: group coordinator, `__consumer_offsets`, rebalancing, offset commits
- [ ] **Long-poll fetch** (`fetch.min.bytes`, `fetch.max.wait.ms`)
- [ ] **Idempotent producer** (producer ID + sequence numbers)

### Phase 4: Stretch goals
- [ ] Non-blocking NIO reactor (a selector loop instead of one thread per connection)
- [ ] Transactions and exactly-once delivery
- [ ] Metrics (throughput, latency, replica lag) and a benchmark harness
- [ ] Speak a subset of the **real Kafka wire protocol**, so `kafka-console-consumer` can connect

---

## Notes on the guide

What I found reading the guide's code before starting. I'm keeping these here to check against as I go.

**Is it "from scratch"?** Mostly. The log storage, binary protocol, broker, replication and clients are all
written by hand on top of plain `java.nio`. The one big exception is **ZooKeeper**: it is an external service that
provides coordination (membership, controller election, metadata storage). That's faithful to Kafka before
version 3.x, but modern Kafka replaced it with KRaft, its own Raft quorum. That makes it the most valuable "from scratch" upgrade.

**Known shortcuts and bugs:**
1. **No message framing.** The broker reads into a fixed 1 KB buffer and assumes one `read()` equals one request.
   Messages larger than ~1 KB, TCP splitting one request across reads, or two requests arriving in one read all break it.
   Clients also read the response with a single `read()`.
2. **String lengths.** `topic.length()` (a count of characters) is used as a byte count, so non-ASCII topic names corrupt the encoding.
3. **Multi-segment read bug.** When `readMessages` crosses into the next segment, it opens a new channel but keeps
   reading from the old (closed) one.
4. **Replication is fire-and-forget.** The leader acks the producer before the followers have the message. Followers append at
   *their own* next offset and ignore the leader's offset, so replicas can diverge. There is no ISR and no high watermark,
   and consumers can read data that hasn't been replicated.
5. **Failover is naive.** The new leader is `brokers.get(0)`, even if that broker isn't a replica and doesn't have the data.
   Only the controller's in-memory view is updated; other brokers never reload partition metadata.
6. **Dense index.** One index entry per message (16 bytes), fsynced on every append. Kafka uses a sparse index with relative
   offsets and flushes in batches.
7. **`fsync` on every message.** Correct but slow. Kafka relies on the OS page cache and replication for durability.
8. **Busy-polling I/O.** Non-blocking sockets with `Thread.sleep(50)` loops. It's neither a real selector nor clean blocking I/O.
9. **No consumer groups or committed offsets.** Every consumer starts at offset 0 on one partition it picks by hand.
10. **No tests.**

## References
- [Kafka design docs](https://kafka.apache.org/documentation/#design)
- [KIP-500: Replace ZooKeeper with a self-managed metadata quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)
- [KIP-101: Leader epoch for log truncation](https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+as+Truncation+Point)
- Jay Kreps, *[The Log: What every software engineer should know about real-time data's unifying abstraction](https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying)*
