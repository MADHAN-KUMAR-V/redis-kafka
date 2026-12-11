import { RedisClient } from "../client/redis.js";
import type { KafkaConfig } from "../kafka/config.kafka.js";
import type { CreateTopicsOptions } from "./topic/create/config.create.topic.js";
import { createTopic } from "./topic/create/create.topic.js";
import type { DeleteTopicsOptions } from "./topic/delete/config.delete.topic.js";
import { deleteTopics } from "./topic/delete/delete.topic.js";
import { listTopics } from "./topic/list/list.topic.js";

export class Admin {
  private readonly broker: RedisClient;

  constructor(config: KafkaConfig) {
    const broker = config.brokers[0];

    if (!broker) {
      throw new Error("Atleast one broker required.");
    }

    this.broker = new RedisClient(broker);
  }

  async connect(): Promise<void> {
    await this.broker.connect();
    console.log("Admin connected successfully..");
  }

  async disconnect(): Promise<void> {
    if (!this.broker.isConnected()) {
      throw new Error("No active connection available");
    }

    await this.broker.disconnect();
    console.log("Admin disconnected successfully..");
  }

  async createTopics(options: CreateTopicsOptions): Promise<boolean> {
    return await createTopic(this.broker, options);
  }

  async listTopics(): Promise<string[]> {
    return await listTopics(this.broker);
  }

  async deleteTopics(options: DeleteTopicsOptions): Promise<void> {
    return await deleteTopics(this.broker,options);
  }
}
