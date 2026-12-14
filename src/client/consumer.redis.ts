import type Stream from "node:stream";
import type { RedisClient } from "./redis.js";
import { RELEASE_LOCK_LUA, RENEW_LOCK_LUA } from "./constants.redis.js";

export interface StreamReadResult {
  name: string;
  messages: Array<{
    id: string;
    message: Record<string, string>;
  }>;
}

export interface GroupMember {
  consumerId: string;
  seq: number;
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

export const registerMemberInRedis = async (
  broker: RedisClient,
  groupId: string,
  consumerId: string,
  ttlSeconds: number,
): Promise<number> => {
  const client = broker.getClient();
  const seq = await client.incr(`rk:group:${groupId}:seq`);

  await client.set(`rk:group:${groupId}:member:${consumerId}`, String(seq), {
    EX: ttlSeconds,
  });

  return seq;
};

export const sendHeartbeatInRedis = async (
  broker: RedisClient,
  groupId: string,
  consumerId: string,
  seq: number,
  ttlSeconds: number,
): Promise<void> => {
  const client = broker.getClient();
  await client.set(`rk:group:${groupId}:member:${consumerId}`, String(seq), {
    EX: ttlSeconds,
  });
};

export const getActiveMembersInRedis = async (
  broker: RedisClient,
  groupId: string,
): Promise<GroupMember[]> => {
  const client = broker.getClient();
  const prefix = `rk:group:${groupId}:member:`;
  const keys = await client.keys(`${prefix}*`);

  if (keys.length === 0) {
    return [];
  }

  const values = await client.mGet(keys);
  const members: GroupMember[] = [];

  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const value = values[i];
    if (!key || value === null || value === undefined) {
      continue;
    }

    members.push({
      consumerId: key.slice(prefix.length),
      seq: Number(value),
    });
  }

  return members.sort((a, b) => a.seq - b.seq);
};

export const removeMemberInRedis = async (
  broker: RedisClient,
  groupId: string,
  consumerId: string,
): Promise<void> => {
  const client = broker.getClient();
  await client.del(`rk:group:${groupId}:member:${consumerId}`);
};

export const acquireOrRenewPartitionLockInRedis = async (
  broker: RedisClient,
  groupId: string,
  topic: string,
  partition: number,
  consumerId: string,
  ttlSeconds: number,
): Promise<boolean> => {
  const client = broker.getClient();
  const lockKey = `rk:group:${groupId}:lock:${topic}:partition:${partition}`;

  const acquired = await client.set(lockKey, consumerId, {
    NX: true,
    EX: ttlSeconds,
  });

  if (acquired === "OK") {
    return true;
  }

  const renewed = await broker.eval(
    RENEW_LOCK_LUA,
    [lockKey],
    [consumerId, String(ttlSeconds)],
  );

  return Number(renewed) === 1;
};

export const releasePartitionLockInRedis = async (
  broker: RedisClient,
  groupId: string,
  topic: string,
  partition: number,
  consumerId: string,
): Promise<void> => {
  const lockKey = `rk:group:${groupId}:lock:${topic}:partition:${partition}`;
  await broker.eval(RELEASE_LOCK_LUA, [lockKey], [consumerId]);
};

export const claimPendingInRedis = async (
  broker: RedisClient,
  streamKey: string,
  groupId: string,
  consumerId: string,
  minIdleMs: number,
  count: number,
): Promise<Array<{ id: string; message: Record<string, string> }>> => {
  const client = broker.getClient();

  const result = await client.xAutoClaim(
    streamKey,
    groupId,
    consumerId,
    minIdleMs,
    "0-0",
    { COUNT: count },
  );

  return result.messages as Array<{
    id: string;
    message: Record<string, string>;
  }>;
};