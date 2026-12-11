import type { KafkaConfig } from "./config.kafka.js";

export const validate_config = (config: KafkaConfig): void => {

  if (typeof config !== "object" || config === null) {
    throw new Error("config must be an object");
  }
  
  if (typeof config.clientId !== "string" || !config.clientId.trim()) {
    throw new Error("clientId must be a non-empty string");
  }

  if (
    !Array.isArray(config.brokers) ||
    config.brokers.length === 0 ||
    config.brokers.some(
      (broker) => typeof broker !== "string" || !broker.trim(),
    )
  ) {
    throw new Error("brokers must contain valid, non-empty strings");
  }
};
