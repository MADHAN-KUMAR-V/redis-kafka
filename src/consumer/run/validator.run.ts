import type { TopicSubscription } from "../subscribe/config.subscribe.js";
import type { ConsumerRunConfig } from "./config.run.js";

export const validateRunConfig = (
  options: ConsumerRunConfig,
  subscriptions: Map<string, TopicSubscription>,
): void => {
  if (typeof options !== "object" || options === null) {
    throw new Error("run options must be an object");
  }

  if (typeof options.eachMessage !== "function") {
    throw new Error("eachMessage must be a function");
  }

  if (subscriptions.size === 0) {
    throw new Error("Consumer must subscribe to at least one topic before run()");
  }
};