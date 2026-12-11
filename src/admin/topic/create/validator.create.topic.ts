import type { CreateTopicsOptions } from "./config.create.topic.js";

const TOPIC_NAME_REGEX = /^[a-zA-Z0-9._-]+$/;

export const validateCreateTopics = (options: CreateTopicsOptions): void => {
  // Verify input is valid object
  if (typeof options !== "object" || options === null) {
    throw new Error("createTopics options must be an object");
  }

  // Verify object atleast one topic
  if (!Array.isArray(options.topics) || options.topics.length === 0) {
    throw new Error("topics must be a non-empty array");
  }

  const seenTopics = new Set<string>();

  for (const item of options.topics) {
    if (typeof item !== "object" || item === null) {
      throw new Error("Each topic entry must be an object");
    }

    if (typeof item.topic !== "string" || !item.topic.trim()) {
      throw new Error("Topic name must be a non-empty string");
    }

    if (!TOPIC_NAME_REGEX.test(item.topic)) {
      throw new Error(
        `Invalid topic name "${item.topic}". Only letters, numbers, ".", "_", and "-" are allowed`,
      );
    }

    if (seenTopics.has(item.topic)) {
      throw new Error(
        `Duplicate topic "${item.topic}" in createTopics request`,
      );
    }
    
    seenTopics.add(item.topic);

    if (
      item.numPartitions !== undefined &&
      (!Number.isInteger(item.numPartitions) || item.numPartitions < 1)
    ) {
      throw new Error(
        `numPartitions for topic "${item.topic}" must be an integer >= 1`,
      );
    }

    if (item.replicationFactor !== undefined && item.replicationFactor !== 1) {
      item.replicationFactor = 1;
      console.warn(`replicationFactor for topic "${item.topic}" must be 1 in V1`)
    }
  }
};
