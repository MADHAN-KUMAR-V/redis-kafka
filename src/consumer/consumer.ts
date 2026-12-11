import { RedisClient } from "../client/redis.js";
import type { KafkaConfig } from "../kafka/config.kafka.js";

export class Consumer {
  private readonly broker: RedisClient;

  constructor(config: KafkaConfig) {
    const broker = config.brokers[0];

    if (!broker) {
      throw new Error("Atlease one broker required");
    }

    this.broker = new RedisClient(broker);
  }

  async connect(): Promise<void> {
    await this.broker.connect();
    console.log("Consumer connected successfully..");
  }

  async disconnect(): Promise<void> {
    if (!this.broker.isConnected()) {
      throw new Error("No active connection available");
    }

    await this.broker.disconnect();
    console.log("Consumer disconnected successfully..");
  }

  async subscribe(): Promise<void> {}

  async run(): Promise<void> {}
}
