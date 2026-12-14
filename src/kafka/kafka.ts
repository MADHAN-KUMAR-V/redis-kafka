import { Admin } from "../admin/admin.js";
import type { ConsumerConfig } from "../consumer/config.consumer.js";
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

  consumer(options: ConsumerConfig) {
    return new Consumer(this.config,options);
  }

  admin() {
    return new Admin(this.config);
  }
}
