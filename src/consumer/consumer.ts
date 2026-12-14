import { RedisClient } from "../client/redis.js";
import { randomUUID } from "node:crypto";
import type { KafkaConfig } from "../kafka/config.kafka.js";
import type { ConsumerConfig } from "./config.consumer.js";
import { validateConsumerConfig } from "./validator.consumer.js";
import type {
  SubscribeOptions,
  TopicSubscription,
} from "./subscribe/config.subscribe.js";
import { subscribeTopic } from "./subscribe/subscribe.js";
import type { ConsumerRunConfig } from "./run/config.run.js";
import { startConsumerRunLoop } from "./run/run.js";

export class Consumer {
  private readonly broker: RedisClient;
  private readonly groupId: string;
  private readonly clientId: string;
  private readonly consumerId: string;
  private readonly subscriptions = new Map<string, TopicSubscription>();
  private running = false;
  private runLoopPromise: Promise<void> | null = null;

  constructor(config: KafkaConfig, options: ConsumerConfig) {
    validateConsumerConfig(options);

    const broker = config.brokers[0];

    if (!broker) {
      throw new Error("Atlease one broker required");
    }

    this.broker = new RedisClient(broker);
    this.groupId = options.groupId;
    this.clientId = config.clientId;
    this.consumerId = `${config.clientId}-${randomUUID()}`;
  }

  async connect(): Promise<void> {
    await this.broker.connect();
    console.log("Consumer connected successfully..");
  }

  async disconnect(): Promise<void> {
    if (!this.broker.isConnected()) {
      throw new Error("No active connection available");
    }

    this.running = false;
    if(this.runLoopPromise){
      await this.runLoopPromise;
      this.runLoopPromise = null;
    }

    await this.broker.disconnect();
    console.log("Consumer disconnected successfully..");
  }

  async subscribe(options: SubscribeOptions): Promise<void> {
    await subscribeTopic(
      this.broker,
      this.groupId,
      this.subscriptions,
      options,
    );
  }

  async run(options: ConsumerRunConfig): Promise<void> {
    if (this.running) {
      return;
    }

    this.running = true;

    this.runLoopPromise = startConsumerRunLoop(
      this.broker,
      this.groupId,
      this.consumerId,
      this.subscriptions,
      options,
      () => this.running,
    );
  }
}
