import { CREATE_TOPIC_LUA, DELETE_TOPIC_LUA } from "./constants.redis.js";
import type { RedisClient } from "./redis.js";


export const createTopicInRedis = async (
  broker: RedisClient,
  topic: string,
  numPartitions: number,
  replicationFactor: number,
  partitionsJson: string,
): Promise<boolean> => {
  const metaKey = `rk:${topic}:meta`;

  const offsetKeys = Array.from(
    { length: numPartitions },
    (_, i) => `rk:${topic}:partition:${i}:offset`,
  );

  const streamKeys = Array.from(
    { length: numPartitions },
    (_, i) => `rk:${topic}:partition:${i}`,
  );

  const result = await broker.eval(
    CREATE_TOPIC_LUA,
    ["rk:topics", metaKey, ...offsetKeys, ...streamKeys],
    [
      topic,
      String(numPartitions),
      String(replicationFactor),
      partitionsJson,
      String(Date.now()),
    ],
  );

  return Number(result) === 1;
};

export const listTopicsInRedis = async (
  broker: RedisClient,
): Promise<string[]> => {
  const client = broker.getClient();
  return client.sMembers("rk:topics");
};

export const deleteTopicInRedis = async (
  broker: RedisClient,
  topic: string,
): Promise<boolean> => {

  const metaKey = `rk:${topic}:meta`;

  const result = await broker.eval(
    DELETE_TOPIC_LUA,
    ["rk:topics", metaKey],
    [topic],
  );
  
  return Number(result) === 1;
};