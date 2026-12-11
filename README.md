# redis-kafka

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

## Redis Key Architecture

For a topic `order-service` with `numPartitions: 2`, `redis-kafka` stores:

| Redis Key | Type | Purpose |
|---|---|---|
| `rk:topics` | Set | Registry of all active topic names |
| `rk:order-service:meta` | Hash | Topic & partition metadata (`numPartitions`, `replicationFactor`, `partitions`) |
| `rk:order-service:partition:0` | Stream | Partition 0 ordered message log |
| `rk:order-service:partition:0:offset` | String | Partition 0 integer offset counter |
| `rk:order-service:partition:1` | Stream | Partition 1 ordered message log |
| `rk:order-service:partition:1:offset` | String | Partition 1 integer offset counter |

All topic creation and deletion operations run atomically via Redis Lua scripts.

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

## Roadmap

- **Admin (`createTopics`, `listTopics`, `deleteTopics`)** — Done
- **Producer (`connect`, `disconnect`, `send`)** — Planned
- **Consumer (`connect`, `subscribe`, `run`, `disconnect`)** — Planned

## Requirements

- Node.js >= 18
- Redis >= 6.2

## License

MIT
