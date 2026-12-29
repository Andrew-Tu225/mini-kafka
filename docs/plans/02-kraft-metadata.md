# Plan 02: KRaft-style metadata quorum (no ZooKeeper)

**Status:** not started. The ZooKeeper dependency has been removed from `pom.xml`.

## Why
The guide uses ZooKeeper for broker membership, controller election and topic metadata. Kafka removed
ZooKeeper in 3.x ([KIP-500](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum))
and replaced it with **KRaft**: a small group of controller nodes that agree, using Raft, on an
append-only **metadata log**. Building that by hand is the most "from scratch" part of the project.

## What ZooKeeper did in the guide, and what replaces it

| Job | Guide (ZooKeeper) | mini-kafka (KRaft-style) |
|---|---|---|
| Which brokers are alive | Ephemeral znodes under `/brokers` | Brokers register with the controller and send heartbeats; a missed heartbeat timeout fences the broker |
| Who the controller is | First broker to create `/controller` | The Raft leader of the controller quorum is the active controller |
| Topic and partition metadata | Znodes under `/topics/<t>/partitions/<p>` | Records in the metadata log |
| Telling brokers about changes | ZK watches, plus `TOPIC_NOTIFICATION` | Brokers fetch new records from the metadata log and apply them |

## Design

**Deployment:** start in **combined mode**, where each node runs a broker and a controller in the same process.
The controller quorum is a fixed list of voters, given on the command line like Kafka's `controller.quorum.voters`:
`1@localhost:9191,2@localhost:9192,3@localhost:9193`. The controller listens on its own port, separate from
the broker port.

**Metadata log records** (each one has a type byte and a payload, and is written with the same `Protocol` helpers):
- `RegisterBrokerRecord(brokerId, host, port, epoch)`
- `FenceBrokerRecord(brokerId)` / `UnfenceBrokerRecord(brokerId)`
- `TopicRecord(topicName, topicId)`
- `PartitionRecord(topic, partition, replicas, leader, leaderEpoch)`
- `PartitionChangeRecord(topic, partition, newLeader, newLeaderEpoch)`

Every broker and controller replays these records to build the same in-memory `MetadataImage`
(brokers, topics, partition → leader and replicas). The Metadata request is then answered from that image.

## Tasks

### 1. Raft core (`com.minikafka.controller.raft`)
- [ ] Persistent state: `currentTerm`, `votedFor`, and the log, stored on disk under `data/<nodeId>/__cluster_metadata/`
- [ ] Roles: follower, candidate, leader. Randomized election timeout, heartbeats from the leader
- [ ] `VOTE` request/response (a candidate's term, last log offset and last log term)
- [ ] Log replication. Either `APPEND_ENTRIES` as in the Raft paper, or a Kafka-style `FETCH` from the leader
      that reuses the fetch code. Pick one; the Raft paper's version is easier to follow first
- [ ] Commit index: an entry is committed once a majority has it. Only apply committed entries
- [ ] Log truncation when a follower's log conflicts with the leader's
- [ ] Unit tests with an in-memory transport: elect a leader, replicate entries, the leader fails and a new
      one is elected, a minority partition can't commit

### 2. Controller (`com.minikafka.controller`)
- [ ] The active controller (the Raft leader) is the only node that writes metadata records
- [ ] Handle `CREATE_TOPIC`: validate it, assign replicas (round-robin over unfenced brokers), and append
      `TopicRecord` + `PartitionRecord`s. Reply only once they're committed
- [ ] Broker registration and heartbeats: `BROKER_REGISTRATION`, `BROKER_HEARTBEAT`. Fence a broker after a timeout
- [ ] When a broker is fenced, elect a new leader **from that partition's replicas** (this fixes the guide's
      `brokers.get(0)` bug) and append a `PartitionChangeRecord`
- [ ] Non-leader controllers reply with a `NOT_CONTROLLER` error and the current leader's ID

### 3. Broker side
- [ ] On startup, register with the controller quorum and keep sending heartbeats
- [ ] Fetch the metadata log from the controller and apply records to the local `MetadataImage`
- [ ] Create or remove local partition logs when a `PartitionRecord` assigns this broker as a replica
- [ ] Answer `METADATA` requests from the `MetadataImage`
- [ ] Reject produce/fetch requests for partitions this broker doesn't lead with a `NOT_LEADER` error

### 4. Protocol additions (coordinate with [01-protocol.md](01-protocol.md))
- [ ] New request types: `VOTE`, `APPEND_ENTRIES` (or a metadata `FETCH`), `BROKER_REGISTRATION`, `BROKER_HEARTBEAT`
- [ ] A separate type-byte range for controller messages (e.g. `0x30`–`0x3F`)
- [ ] Probably remove `TOPIC_NOTIFICATION`, since the metadata log replaces it

### 5. Integration test
- [ ] Start 3 combined nodes in one JVM on random ports; check that one controller leader is elected
- [ ] Create a topic, produce through the leader, fetch the messages back
- [ ] Kill the controller leader: a new one is elected and metadata survives
- [ ] Kill a partition leader: a replica takes over and the clients find it through Metadata

## Suggested order
1. Raft core with an in-memory transport and tests (no networking)
2. Put Raft on real sockets using the `Protocol` framing
3. Metadata records and `MetadataImage` replay
4. Controller handles create-topic, registration and heartbeats
5. Brokers consume the metadata log; then the 3-node integration test

## Simplifications for now
- A fixed voter set (no adding or removing controllers)
- No metadata snapshots; replay the whole log on startup (Kafka snapshots it with `__cluster_metadata` checkpoints)
- Combined mode only, no dedicated controller-only nodes

## References
- [KIP-500](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum), [KIP-595: A Raft Protocol for the Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-595%3A+A+Raft+Protocol+for+the+Metadata+Quorum), [KIP-631: The Quorum-based Kafka Controller](https://cwiki.apache.org/confluence/display/KAFKA/KIP-631%3A+The+Quorum-based+Kafka+Controller)
- Ongaro & Ousterhout, [*In Search of an Understandable Consensus Algorithm* (Raft)](https://raft.github.io/raft.pdf)
