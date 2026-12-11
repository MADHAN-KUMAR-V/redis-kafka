import type { RedisClient } from "../../../client/redis.js";
import { listTopicsInRedis } from "../../../client/topic.redis.js";

export const listTopics = async (broker: RedisClient): Promise<string[]> => {
  return await listTopicsInRedis(broker);
};
