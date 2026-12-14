import type { ConsumerConfig } from "./config.consumer.js";

const GROUP_ID_REGEX = /^[a-zA-Z0-9._-]+$/;

export const validateConsumerConfig = (options: ConsumerConfig): void => {
  if (typeof options !== "object" || options === null) {
    throw new Error("consumer options must be an object");
  }

  if (typeof options.groupId !== "string" || !options.groupId.trim()) {
    throw new Error("groupId must be a non-empty string");
  }

  if (!GROUP_ID_REGEX.test(options.groupId)) {
    throw new Error(
      `Invalid groupId "${options.groupId}". Only letters, numbers, ".", "_", and "-" are allowed`,
    );
  }
};
