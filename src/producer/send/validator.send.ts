import type { ProducerSendOptions } from "./config.send.js";

export const validateSendOptions = (options: ProducerSendOptions): void => {
  // Verify input is valid object
  if (typeof options !== "object" || options === null) {
    throw new Error("send options must be an object");
  }

  // Verify valid topic name
  if (typeof options.topic !== "string" || !options.topic.trim()) {
    throw new Error("topic must be a non-empty string");
  }

  // Check message present or not
  if (!Array.isArray(options.messages) || options.messages.length === 0) {
    throw new Error("messages must be a non-empty array");
  }

  // Validate messages
  for (const msg of options.messages) {
    if (typeof msg !== "object" || msg === null) {
      throw new Error("Each message must be an object");
    }

    if (typeof msg.value !== "string") {
      throw new Error("Each message must have a string value");
    }

    if (
      msg.key !== undefined &&
      msg.key !== null &&
      typeof msg.key !== "string"
    ) {
      throw new Error("Message key must be a string or null");
    }
  }
};
