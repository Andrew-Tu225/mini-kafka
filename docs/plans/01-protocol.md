# Plan 01: Finish the wire protocol layer

**Status:** client encoders/decoders and server request decoders done, with tests. Response encoders still to do.

## Where it stands

All protocol code is in `com.minikafka.common.protocol.Protocol`. The data classes are in `com.minikafka.common.model`.

| Message | Constant | Encoder | Decoder |
|---|---|---|---|
| Produce request | `PRODUCE` | ✅ `encodeProduceRequest` | ✅ `decodeProduceRequest` |
| Fetch request | `FETCH` | ✅ `encodeFetchRequest` | ✅ `decodeFetchRequest` |
| Metadata request | `METADATA` | ✅ `encodeMetadataRequest` | ✅ (type byte only, nothing to decode) |
| CreateTopic request | `CREATE_TOPIC` | ✅ `encodeCreateTopicRequest` | ✅ `decodeCreateTopicRequest` |
| Produce response | `PRODUCE_RESPONSE` | ⬜ `encodeProduceResponse` | ✅ `decodeProduceResponse` |
| Fetch response | `FETCH_RESPONSE` | ⬜ `encodeFetchResponse` | ✅ `decodeFetchResponse` |
| Metadata response | `METADATA_RESPONSE` | ⬜ `encodeMetadataResponse` | ✅ `decodeMetadataResponse` |
| CreateTopic response | `CREATE_TOPIC_RESPONSE` | ⬜ | ⬜ |
| Error response | `ERROR_RESPONSE` | ⬜ `encodeErrorResponse` | ✅ (inside each response decoder) |
| Replicate | `REPLICATE` | ✅ `encodeReplicationRequest` | ✅ `decodeReplicationRequest` |
| Replicate ack | `REPLICATE_ACK` | ⬜ | ⬜ |
| Topic notification | `TOPIC_NOTIFICATION` | ✅ `encodeTopicNotification` | ✅ `decodeTopicNotification` |

Framing (`frame()`: a 4-byte size, then the payload) and the length-checked read helpers
(`readString`, `readBytes`, `readCount`) are done.

## Tasks

### 1. Conventions to settle first
- [x] **Who reads the type byte.** Decided: on the broker, the dispatcher reads the request type byte, and request
      decoders start at the first field. On the client, response decoders read the type byte themselves, because
      they need to spot `ERROR_RESPONSE`.
- [ ] Add a `writeString(ByteBuffer, String)` helper to match `readString`, and use it in every encoder.
- [ ] Rename the parameter `numPartitions` → `partition` in `encodeReplicationRequest`, and `maxByte` → `maxBytes`.
- [ ] Make `Protocol` `final` with a private constructor.
- [ ] Move the error message types to an `ErrorCode` enum (e.g. `UNKNOWN_TOPIC`, `NOT_LEADER`,
      `TOPIC_ALREADY_EXISTS`, `INVALID_REPLICATION_FACTOR`, `OFFSET_OUT_OF_RANGE`), sent as a `short` before the message text.
- [ ] Optional: turn the request type constants into an `ApiKey` enum with explicit wire IDs.

### 2. Broker side: request decoders
- [x] `decodeProduceRequest` → `ProduceRequest(topic, partition, message)`
- [x] `decodeFetchRequest` → `FetchRequest(topic, partition, offset, maxBytes)`
- [x] `decodeCreateTopicRequest` → `CreateTopicRequest(topic, numPartitions, replicationFactor)`
- [x] `decodeReplicationRequest` (kept for Phase 1, see section 5)
- [x] Add the request classes to `common.model` (`ProduceRequest`, `FetchRequest`, `CreateTopicRequest`, `ReplicateRequest`)

### 3. Broker side: response encoders
Each one has to write exactly the fields its decoder reads, in the same order.
- [ ] `encodeProduceResponse(long offset, byte status)`
- [ ] `encodeFetchResponse(byte[][] messages)`. **On hold:** whether to add a `long baseOffset` before the
      message count, so the client knows each message's offset (see the "Design gap" note below)
- [ ] `encodeMetadataResponse(List<BrokerInfo>, List<TopicMetadata>)`
- [ ] `encodeCreateTopicResponse` and `decodeCreateTopicResponse` (success, or an error code)
- [ ] `encodeErrorResponse(String message)` (later: `ErrorCode`, then message)

### 4. Socket helpers
- [ ] `readFrame(InputStream / ReadableByteChannel)`: read the 4-byte size, check `0 < size <= MAX_FRAME_SIZE`,
      then read exactly `size` bytes, looping until the whole frame has arrived
- [ ] `send(WritableByteChannel, ByteBuffer payload)`: frame the payload and loop until it's all written
- [ ] Add a `MAX_FRAME_SIZE` constant (e.g. 16 MiB)

### 5. Replication and notification messages (decide with the KRaft plan)
- `TOPIC_NOTIFICATION` is how the guide's controller tells brokers about new topics. With KRaft, brokers learn
  about new topics by reading the metadata log ([02-kraft-metadata.md](02-kraft-metadata.md)), so this message
  will probably go away.
- `REPLICATE` / `REPLICATE_ACK` are push-based replication. Phase 3 switches to pull-based replication, where
  followers send Fetch requests to the leader. Keep them for Phase 1, but don't invest much in them.

### 6. Tests (`src/test/java/com/minikafka/common/protocol/ProtocolTest.java`)
- [x] Round trip for every **request**: `decode(encode(x))` equals `x`
- [ ] Round trip for every **response** (the response decoder tests build bytes by hand until the encoders exist)
- [x] Non-ASCII topic names (e.g. `"café"`, `"主题"`) survive a round trip
- [ ] Empty values: an empty message, zero messages in a fetch, no topics in metadata
- [x] Corrupt input is rejected: a negative string length, a length past `remaining()`, a huge count
- [x] `frame()`: the size prefix equals the payload size, and the returned buffer is ready to read

## Design gap: offsets in the Fetch response (on hold)
`FetchResult` carries only message bytes. Today the client has to assume the messages are contiguous and
start exactly at the requested offset. Adding a `long baseOffset` to the response removes that assumption.
Decide before writing `encodeFetchResponse`, because it changes the wire format.

## Done when
Every message in the table has an encoder and a decoder (or is deliberately dropped), and `ProtocolTest`
passes with `mvn test`.
