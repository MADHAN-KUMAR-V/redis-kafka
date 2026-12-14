export interface SubscribeOptions{
    topic: string,
    fromBeginning?: boolean
}

export interface TopicSubscription{
    topic: string,
    numPartitions: number,
    fromBeginning: boolean
}