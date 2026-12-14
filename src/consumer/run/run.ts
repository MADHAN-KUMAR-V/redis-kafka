import {
  ackMessageInRedis,
  acquireOrRenewPartitionLockInRedis,
  claimPendingInRedis,
  commitOffsetInRedis,
  getActiveMembersInRedis,
  readGroupInRedis,
  registerMemberInRedis,
  releasePartitionLockInRedis,
  removeMemberInRedis,
  sendHeartbeatInRedis,
} from "../../client/consumer.redis.js";
import type { RedisClient } from "../../client/redis.js";
import type { TopicSubscription } from "../subscribe/config.subscribe.js";
import { getAssignedTargets, type StreamTarget } from "./assigner.run.js";
import type { ConsumerRunConfig } from "./config.run.js";
import { validateRunConfig } from "./validator.run.js";

const READ_COUNT = 10;
const BLOCK_MS = 2000;
const SESSION_TTL_SECONDS = 10;
const HEARTBEAT_INTERVAL_MS = 3000;
const IDLE_SLEEP_MS = 500;
const CLAIM_MIN_IDLE_MS = 10_000;

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

const parseHeaders = (raw: string | undefined): Record<string, string> => {
  if (!raw) {
    return {};
  }

  try {
    return JSON.parse(raw) as Record<string, string>;
  } catch {
    return {};
  }
};

export const startConsumerRunLoop = (
  broker: RedisClient,
  groupId: string,
  consumerId: string,
  subscriptions: Map<string, TopicSubscription>,
  options: ConsumerRunConfig,
  isRunning: () => boolean,
): Promise<void> => {
  validateRunConfig(options, subscriptions);

  const allTargets: StreamTarget[] = [];

  const streamMeta = new Map<string, StreamTarget>();

  for (const sub of subscriptions.values()) {
    for (let i = 0; i < sub.numPartitions; i++) {
      const streamKey = `rk:${sub.topic}:partition:${i}`;

      const target: StreamTarget = {
        streamKey,
        topic: sub.topic,
        partition: i,
      };

      allTargets.push(target);

      streamMeta.set(streamKey, target);
    }
  }

  return (async () => {
    const seq = await registerMemberInRedis(
      broker,
      groupId,
      consumerId,
      SESSION_TTL_SECONDS,
    );

    let lastHeartbeatAt = Date.now();
    const heldLocks = new Map<string, StreamTarget>();

    const processMessage = async (
      streamKey: string,
      meta: StreamTarget,
      entry: { id: string; message: Record<string, string> },
    ): Promise<void> => {
      const fields = entry.message;
      const offset = fields.offset ?? "0";
      const key =
        fields.key === undefined || fields.key === "" ? null : fields.key;
      const value = fields.value ?? "";
      const timestamp = fields.timestamp ?? "";
      const headers = parseHeaders(fields.headers);

      await options.eachMessage({
        topic: meta.topic,
        partition: meta.partition,
        message: { key, value, headers, timestamp, offset },
      });

      await ackMessageInRedis(broker, streamKey, groupId, entry.id);

      await commitOffsetInRedis(
        broker,
        groupId,
        meta.topic,
        meta.partition,
        String(Number(offset) + 1),
      );
    };

    try {
      while (isRunning() && broker.isConnected()) {
        const now = Date.now();
        if (now - lastHeartbeatAt >= HEARTBEAT_INTERVAL_MS) {
          await sendHeartbeatInRedis(
            broker,
            groupId,
            consumerId,
            seq,
            SESSION_TTL_SECONDS,
          );
          lastHeartbeatAt = now;
        }

        const members = await getActiveMembersInRedis(broker, groupId);
        const desiredTargets = getAssignedTargets(
          members,
          consumerId,
          allTargets,
        );
        const desiredKeys = new Set(desiredTargets.map((t) => t.streamKey));

        // 1. Release locks for partitions no longer assigned to this worker
        for (const [streamKey, target] of heldLocks) {
          if (!desiredKeys.has(streamKey)) {
            await releasePartitionLockInRedis(
              broker,
              groupId,
              target.topic,
              target.partition,
              consumerId,
            );
            heldLocks.delete(streamKey);
          }
        }

        // 2. Acquire or renew locks for assigned partitions
        const ownedStreamKeys: string[] = [];
        for (const target of desiredTargets) {
          const ok = await acquireOrRenewPartitionLockInRedis(
            broker,
            groupId,
            target.topic,
            target.partition,
            consumerId,
            SESSION_TTL_SECONDS,
          );

          if (ok) {
            heldLocks.set(target.streamKey, target);
            ownedStreamKeys.push(target.streamKey);
          } else {
            heldLocks.delete(target.streamKey);
          }
        }

        // 3. If no partitions owned (standby or waiting for lock release), stay idle
        if (ownedStreamKeys.length === 0) {
          await sleep(IDLE_SLEEP_MS);
          continue;
        }

        // 4. Reclaim stuck pending messages from crashed workers
        for (const streamKey of ownedStreamKeys) {
          const meta = streamMeta.get(streamKey);
          if (!meta) {
            continue;
          }

          const pending = await claimPendingInRedis(
            broker,
            streamKey,
            groupId,
            consumerId,
            CLAIM_MIN_IDLE_MS,
            READ_COUNT,
          );

          for (const entry of pending) {
            if (!isRunning()) {
              return;
            }

            await processMessage(streamKey, meta, entry);
          }
        }

        // 5. Read only from partitions exclusively locked by this worker
        const result = await readGroupInRedis(
          broker,
          groupId,
          consumerId,
          ownedStreamKeys,
          READ_COUNT,
          BLOCK_MS,
        );

        if (!result) {
          continue;
        }

        for (const stream of result) {
          const meta = streamMeta.get(stream.name);
          if (!meta) {
            continue;
          }

          for (const entry of stream.messages) {
            if (!isRunning()) {
              return;
            }

            await processMessage(stream.name, meta, entry);
          }
        }
      }
    } finally {
      if (broker.isConnected()) {
        for (const target of heldLocks.values()) {
          await releasePartitionLockInRedis(
            broker,
            groupId,
            target.topic,
            target.partition,
            consumerId,
          );
        }

        await removeMemberInRedis(broker, groupId, consumerId);
      }
    }
  })();
};
