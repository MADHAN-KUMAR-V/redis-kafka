import { RedisClient } from "../client/redis.js";
import type { KafkaConfig } from "../kafka/config.kafka.js";
import { sendMessages } from "./send/send.js";
import type {
  ProducerSendOptions,
  RecordMetadata,
} from "./send/config.send.js";
export class Producer {
  private readonly broker: RedisClient;
  private readonly clientId: string;
  private readonly topicPartitionCache = new Map<string, number>();
  private readonly roundRobinMap = new Map<string, number>();

  constructor(config: KafkaConfig) {
    const broker = config.brokers[0];

    if (!broker) {
      throw new Error("Atleast one broker required");
    }

    this.broker = new RedisClient(broker);

    this.clientId = config.clientId;
  }

  async connect(): Promise<void> {
    await this.broker.connect();
    console.log("Producer connected successfully..");
  }

  async disconnect(): Promise<void> {
    if (!this.broker.isConnected()) {
      throw new Error("No active connection available");
    }

    await this.broker.disconnect();
    console.log("Producer disconnected successfully..");
  }

  async send(options: ProducerSendOptions): Promise<RecordMetadata[]> {
    return await sendMessages(
      this.broker,
      this.clientId,
      this.topicPartitionCache,
      this.roundRobinMap,
      options,
    );
  }
}
