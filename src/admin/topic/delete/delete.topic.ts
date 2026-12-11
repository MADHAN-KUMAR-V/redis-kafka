import type { RedisClient } from "../../../client/redis.js";
import { validateDeleteTopics } from "./validator.delete.topic.js";
import { deleteTopicInRedis } from "../../../client/topic.redis.js";
import type { DeleteTopicsOptions } from "./config.delete.topic.js";

export const deleteTopics = async (
  broker: RedisClient,
  options: DeleteTopicsOptions,
) => {
  validateDeleteTopics(options);

  for (const topic of options.topics) {
    const deleted = await deleteTopicInRedis(broker, topic);

    if (!deleted) {
      throw new Error(`Topic "${topic}" does not exist`);
    }

    console.log(`Topic deleted: ${topic}`)
  }
};
