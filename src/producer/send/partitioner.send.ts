import { murmur2 } from "./murmur2.js";

export const pickPartition = (
  topic: string,
  key: string | null | undefined,
  numPartitions: number,
  roundRobinMap: Map<string, number>,
): number => {
  // Single partition
  if (numPartitions <= 1) {
    return 0;
  }

  // If key present
  if (key !== undefined && key !== null) {
    return murmur2(key) % numPartitions;
  }

  // If key not present
  const current = roundRobinMap.get(topic) ?? 0;

  roundRobinMap.set(topic, (current + 1) % numPartitions);

  return current;
};
