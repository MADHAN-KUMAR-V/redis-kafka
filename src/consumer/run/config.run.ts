export interface KafkaMessage {
  key: string | null;
  value: string;
  headers: Record<string, string>;
  timestamp: string;
  offset: string;
}

export interface EachMessagePayload {
  topic: string;
  partition: number;
  message: KafkaMessage;
}

export interface ConsumerRunConfig {
  eachMessage: (payload: EachMessagePayload) => Promise<void>;
}
