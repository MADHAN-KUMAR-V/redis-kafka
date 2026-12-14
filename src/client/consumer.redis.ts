import type Stream from "node:stream";
import type { RedisClient } from "./redis.js";

export interface StreamReadResult {
  name: string;
  messages: Array<{
    id: string;
    message: Record<string, string>;
  }>;
}

export const ensureConsumerGroupInRedis = async (
  broker: RedisClient,
  streamKey: string,
  groupId: string,
  fromBeginning: boolean,
): Promise<void> => {
  const client = broker.getClient();
  const startId = fromBeginning ? "0" : "$";

  try {
    await client.xGroupCreate(streamKey, groupId, startId, { MKSTREAM: true });
  } catch (error) {
    if (error instanceof Error && error.message.includes("BUSYGROUP")) {
      return;
    }

    throw error;
  }
};

export const readGroupInRedis = async (
  broker: RedisClient,
  groupId: string,
  consumerId: string,
  streamKeys: string[],
  count: number,
  blockMs: number,
): Promise<StreamReadResult[] | null> => {
  const client = broker.getClient();

  const result = await client.xReadGroup(
    groupId,
    consumerId,
    streamKeys.map((key) => ({ key, id: ">" })),
    { COUNT: count, BLOCK: blockMs },
  );

  return result as StreamReadResult[] | null;
};

export const ackMessageInRedis = async (
  broker: RedisClient,
  streamKey: string,
  groupId: string,
  messageId: string,
): Promise<void> => {
  const client = broker.getClient();

  await client.xAck(streamKey, groupId, messageId);
};

export const commitOffsetInRedis = async (
  broker: RedisClient,
  groupId: string,
  topic: string,
  partition: number,
  nextOffset: string,
): Promise<void> => {
  const client = broker.getClient();

  await client.set(
    `rk:group:${groupId}:${topic}:partition:${partition}:offset`,
    nextOffset,
  );
};
