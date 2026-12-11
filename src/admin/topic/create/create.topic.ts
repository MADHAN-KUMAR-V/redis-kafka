import type { RedisClient } from "../../../client/redis.js";
import { createTopicInRedis } from "../../../client/topic.redis.js";
import type { CreateTopicsOptions } from "./config.create.topic.js";
import { validateCreateTopics } from "./validator.create.topic.js";
import { randomUUID } from "node:crypto";

export const createTopic = async (
  broker: RedisClient,
  options: CreateTopicsOptions,
): Promise<boolean> => {
  validateCreateTopics(options);

  let allCreated = true;

  for (const item of options.topics) {
    const numPartitions = item.numPartitions ?? 1;

    const replicationFactor = 1;

    const partitions = Array.from({ length: numPartitions }, (_, i) => ({
      part_no: i,
      part_id: randomUUID(),
      part_name: `rk:${item.topic}:partition:${i}`,
      leader: true,
    }));

    const created = await createTopicInRedis(
      broker,
      item.topic,
      numPartitions,
      replicationFactor,
      JSON.stringify(partitions),
    );

    if (!created) {
      allCreated = false;
      console.warn(`Duplicate topic : ${item.topic}`);
    } else {
      console.log(`Topic created: ${item.topic}`);
    }
  }

  return allCreated;
};
