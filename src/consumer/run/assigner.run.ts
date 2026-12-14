import type { GroupMember } from "../../client/consumer.redis.js";

export interface StreamTarget {
  streamKey: string;
  topic: string;
  partition: number;
}

export const getAssignedTargets = (
  members: GroupMember[],
  consumerId: string,
  allTargets: StreamTarget[],
): StreamTarget[] => {
  if (members.length === 0 || allTargets.length === 0) {
    return [];
  }

  const myIndex = members.findIndex((m) => m.consumerId === consumerId);

  if (myIndex === -1) {
    return [];
  }

  return allTargets.filter((_, index) => index % members.length === myIndex);
};
