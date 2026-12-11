export interface ProducerMessage {
  key?: string | null;
  value: string;
}

export interface ProducerSendOptions {
  topic: string;
  messages: ProducerMessage[];
}

export interface RecordMetadata {
  topicName: string;
  partition: number;
  errorCode: number;
  offset: string;
  timestamp: string;
}
