import {
  getTopicPartitionsInRedis,
  produceMessageInRedis,
} from "../../client/producer.redis.js";
import type { RedisClient } from "../../client/redis.js";
import type { ProducerSendOptions, RecordMetadata } from "./config.send.js";
import { pickPartition } from "./partitioner.send.js";
import { validateSendOptions } from "./validator.send.js";

export const sendMessages = async (
  broker: RedisClient,
  clientId: string,
  topicPartitionCache: Map<string, number>,
  roundRobinMap: Map<string, number>,
  options: ProducerSendOptions,
): Promise<RecordMetadata[]> => {
  validateSendOptions(options);

  let numPartitions = topicPartitionCache.get(options.topic);

  if (numPartitions === undefined) {
    const fetched = await getTopicPartitionsInRedis(broker, options.topic);

    if (fetched === null) {
      throw new Error(`Topic ${options.topic} does not exits`);
    }

    numPartitions = fetched;

    topicPartitionCache.set(options.topic, numPartitions);
  }

  const headersJson = JSON.stringify({ clientId });

  const results: RecordMetadata[] = [];

  for (const msg of options.messages) {
    const partition = pickPartition(
      options.topic,
      msg.key,
      numPartitions,
      roundRobinMap,
    );

    const timestamp = String(Date.now());
    const key = msg.key ?? "";

    const offset = await produceMessageInRedis(
      broker,
      options.topic,
      partition,
      key,
      msg.value,
      headersJson,
      timestamp,
    );

    if (offset === null) {
      topicPartitionCache.delete(options.topic);
      throw new Error(`Topic ${options.topic} does not exits`);
    }

    results.push({
      topicName: options.topic,
      partition,
      errorCode: 0,
      offset,
      timestamp,
    });
  }

  return results;
};
