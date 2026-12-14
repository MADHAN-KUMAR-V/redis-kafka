import { ensureConsumerGroupInRedis } from "../../client/consumer.redis.js";
import { getTopicPartitionsInRedis } from "../../client/producer.redis.js";
import type { RedisClient } from "../../client/redis.js";
import type {
  SubscribeOptions,
  TopicSubscription,
} from "./config.subscribe.js";
import { validateSubscribeOptions } from "./validator.subscribe.js";

export const subscribeTopic = async (
  broker: RedisClient,
  groupId: string,
  subscriptions: Map<string, TopicSubscription>,
  options: SubscribeOptions,
): Promise<void> => {
  validateSubscribeOptions(options);

  const numPartitions = await getTopicPartitionsInRedis(broker, options.topic);

  if (numPartitions === null) {
    throw new Error(`Topic "${options.topic}" does not exist`);
  }

  const fromBeginning = options.fromBeginning ?? false;

  for (let i = 0; i < numPartitions; i++) {
    const streamKey = `rk:${options.topic}:partition:${i}`;

    await ensureConsumerGroupInRedis(broker, streamKey, groupId, fromBeginning);
  }

  subscriptions.set(options.topic, {
    topic: options.topic,
    numPartitions,
    fromBeginning,
  });
};
