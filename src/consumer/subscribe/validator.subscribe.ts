import type { SubscribeOptions } from "./config.subscribe.js";

export const validateSubscribeOptions = (options: SubscribeOptions): void => {
  if (typeof options !== "object" || options === null) {
    throw new Error("subscribe options must be an object");
  }

  if (typeof options.topic !== "string" || !options.topic.trim()) {
    throw new Error("topic must be a non-empty string");
  }

  if (
    options.fromBeginning !== undefined &&
    typeof options.fromBeginning !== "boolean"
  ) {
    throw new Error("fromBeginning must be a boolean");
  }
};
