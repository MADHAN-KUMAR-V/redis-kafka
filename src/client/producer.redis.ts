import { PRODUCE_MESSAGE_LUA } from "./constants.redis.js";
import type { RedisClient } from "./redis.js";

export const getTopicPartitionsInRedis = async (
  broker: RedisClient,
  topic: string,
): Promise<number | null> => {
  const client = broker.getClient();

  const value = await client.hGet(`rk:${topic}:meta`, "numPartitions");

  if (value === null) {
    return null;
  }

  return Number(value);
};

export const produceMessageInRedis = async (
  broker: RedisClient,
  topic: string,
  partition: number,
  key: string,
  value: string,
  headerJson: string,
  timestamp: string,
): Promise<string | null> => {
  const metaKey = `rk:${topic}:meta`;

  const offsetKey = `rk:${topic}:partition:${partition}:offset`;

  const streamKey = `rk:${topic}:partition:${partition}`;

  let result = await broker.eval(
    PRODUCE_MESSAGE_LUA,
    [metaKey, offsetKey, streamKey],
    [key, value, headerJson, timestamp],
  );

  if (result === null || result === undefined) {
    return null;
  }

  return String(result);
};
