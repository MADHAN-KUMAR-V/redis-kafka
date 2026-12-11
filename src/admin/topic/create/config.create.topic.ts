export interface TopicConfig {
  topic: string;
  numPartitions?: number;
  replicationFactor?: number;
}

export interface CreateTopicsOptions {
  topics: TopicConfig[];
}