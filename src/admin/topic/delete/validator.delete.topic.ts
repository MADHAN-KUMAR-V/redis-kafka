import type { DeleteTopicsOptions } from "./config.delete.topic.js";

export const validateDeleteTopics = (options: DeleteTopicsOptions): void => {
  // check options is valid
  if (typeof options !== "object" || options === null) {
    throw new Error("deleteTopics options must be an object");
  }

  // check options is present
  if (!Array.isArray(options.topics) || options.topics.length === 0) {
    throw new Error("topics must be a non-empty array");
  }

  for (const topic of options.topics) {
    if (typeof topic !== "string" || !topic.trim()) {
      throw new Error("Each topic name must be a non-empty string");
    }
  }
};
