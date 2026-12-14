# redis-kafka `Beta`

> **Beta:** This package is under active development. APIs and internal behavior may change.

Lightweight, KafkaJS-inspired messaging library for Node.js powered by Redis and Redis Streams.

No Kafka. No Zookeeper. Just Redis.

## Install

```bash
npm install redis-kafka redis
```

## Usage

### Initialize `Kafka`

```typescript
import { Kafka } from "redis-kafka";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["redis://localhost:6379"],
});
```

### Admin Operations

```typescript
const admin = kafka.admin();

await admin.connect();

// Create topics with partitions
const created = await admin.createTopics({
  topics: [
    {
      topic: "order-service",
      numPartitions: 2,
      replicationFactor: 1,
    },
  ],
});

// List all topics
const topics = await admin.listTopics();
console.log(topics); // ["order-service"]

// Delete topics
await admin.deleteTopics({
  topics: ["order-service"],
});

await admin.disconnect();
```

### Producer Operations

```typescript
const producer = kafka.producer();

await producer.connect();

const metadata = await producer.send({
  topic: "order-service",
  messages: [
    { key: "order-101", value: "Order created" },
    { value: "Order logged" },
  ],
});

console.log(metadata);

await producer.disconnect();
```

### Consumer Operations

```typescript
const consumer = kafka.consumer({ groupId: "order-workers" });

await consumer.connect();

await consumer.subscribe({
  topic: "order-service",
  fromBeginning: true,
});

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    console.log({
      topic,
      partition,
      offset: message.offset,
      key: message.key,
      value: message.value,
      headers: message.headers,
      timestamp: message.timestamp,
    });
  },
});

// When shutting down:
// await consumer.disconnect();
```

## API

### `new Kafka(config)`

| Option | Type | Required | Description |
|---|---|---|---|
| `clientId` | `string` | Yes | Logical application identifier |
| `brokers` | `string[]` | Yes | Redis connection URLs (single broker in current version) |

### `kafka.admin()`

- `admin.connect(): Promise<void>` — Connects the admin Redis client.
- `admin.disconnect(): Promise<void>` — Disconnects the admin Redis client.
- `admin.createTopics({ topics }): Promise<boolean>` — Creates topics; returns `true` if newly created, `false` if any already existed.
- `admin.listTopics(): Promise<string[]>` — Returns all existing topic names.
- `admin.deleteTopics({ topics }): Promise<void>` — Atomically removes topic metadata, offset counters, and partition streams.

### `kafka.producer()`

- `producer.connect(): Promise<void>` — Connects the producer Redis client.
- `producer.disconnect(): Promise<void>` — Disconnects the producer Redis client.
- `producer.send({ topic, messages }): Promise<RecordMetadata[]>` — Sends `{ key?, value }` messages to topic partitions (Murmur2 hash when `key` is provided, round-robin otherwise), attaches `headers: { clientId }`, and returns `{ topicName, partition, errorCode, offset, timestamp }[]`.

### `kafka.consumer({ groupId })`

- `consumer.connect(): Promise<void>` — Connects the consumer Redis client.
- `consumer.disconnect(): Promise<void>` — Stops the run loop cleanly and disconnects the consumer Redis client.
- `consumer.subscribe({ topic, fromBeginning? }): Promise<void>` — Subscribes to a topic and ensures Redis Stream consumer groups exist on all partitions (`fromBeginning` defaults to `false`).
- `consumer.run({ eachMessage }): Promise<void>` — Reads messages via blocking `XREADGROUP`, invokes `eachMessage({ topic, partition, message })`, acknowledges entries with `XACK`, and records committed offsets (`offset + 1`).

> **Note:** Exclusive partition ownership, heartbeats, rebalancing, and pending message retry (`XAUTOCLAIM`) are planned for a future release.

## Requirements

- Node.js >= 18
- Redis >= 6.2

## License

MIT
