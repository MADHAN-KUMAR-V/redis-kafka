import { Admin } from "../admin/admin.js";
import { Consumer } from "../consumer/consumer.js";
import { Producer } from "../producer/producer.js";
import type { KafkaConfig } from "./config.kafka.js";
import { validate_config } from "./validator.kafka.js";

export class Kafka {
  private readonly config: KafkaConfig;

  constructor(config: KafkaConfig) {
    validate_config(config);

    this.config = config;
  }

  producer() {
    return new Producer(this.config);
  }

  consumer() {
    return new Consumer(this.config);
  }

  admin() {
    return new Admin(this.config);
  }
}
