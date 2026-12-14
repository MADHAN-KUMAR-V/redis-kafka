import {
  ackMessageInRedis,
  commitOffsetInRedis,
  readGroupInRedis,
} from "../../client/consumer.redis.js";
import type { RedisClient } from "../../client/redis.js";
import type { TopicSubscription } from "../subscribe/config.subscribe.js";
import type { ConsumerRunConfig } from "./config.run.js";
import { validateRunConfig } from "./validator.run.js";

interface StreamTarget {
  topic: string;
  partition: number;
}

const READ_COUNT = 10;
const BLOCK_MS = 2000;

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

  const streamKeys: string[] = [];
  const streamMeta = new Map<string, StreamTarget>();

  for (const sub of subscriptions.values()) {
    for (let i = 0; i < sub.numPartitions; i++) {
      const streamKey = `rk:${sub.topic}:partition:${i}`;
      streamKeys.push(streamKey);
      streamMeta.set(streamKey, { topic: sub.topic, partition: i });
    }
  }

  return (async () => {
    while (isRunning() && broker.isConnected()) {
      const result = await readGroupInRedis(
        broker,
        groupId,
        consumerId,
        streamKeys,
        READ_COUNT,
        BLOCK_MS,
      );

      if (!result) {
        continue;
      }

      for (const stream of result) {
        let meta = streamMeta.get(stream.name);

        if (!meta) {
          continue;
        }

        for (const entry of stream.messages) {
          if (!isRunning()) {
            return;
          }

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

          await ackMessageInRedis(broker, stream.name, groupId, entry.id);

          await commitOffsetInRedis(
            broker,
            groupId,
            meta.topic,
            meta.partition,
            String(Number(offset) + 1),
          );
        }
      }
    }
  })();
};
