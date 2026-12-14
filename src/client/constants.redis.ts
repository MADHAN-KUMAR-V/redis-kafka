// Create topics
export const CREATE_TOPIC_LUA = `
if redis.call("EXISTS", KEYS[2]) == 1 then
  return 0
end

redis.call("SADD", KEYS[1], ARGV[1])
redis.call(
  "HSET",
  KEYS[2],
  "schemaVersion", "1",
  "topic", ARGV[1],
  "numPartitions", ARGV[2],
  "replicationFactor", ARGV[3],
  "partitions", ARGV[4],
  "createdAt", ARGV[5]
)

local numPartitions = tonumber(ARGV[2])

for i = 3, 2 + numPartitions do
  redis.call("SET", KEYS[i], "0")
end

for i = 3 + numPartitions, #KEYS do
  local id = redis.call("XADD", KEYS[i], "*", "_init", "1")
  redis.call("XDEL", KEYS[i], id)
end

return 1
`;

// delete Topics
export const DELETE_TOPIC_LUA = `
local numPartitions = redis.call("HGET", KEYS[2], "numPartitions")
if not numPartitions then
  return 0
end

local count = tonumber(numPartitions)

redis.call("SREM", KEYS[1], ARGV[1])
redis.call("UNLINK", KEYS[2])

for i = 0, count - 1 do
  redis.call("UNLINK", "rk:" .. ARGV[1] .. ":partition:" .. i .. ":offset")
  redis.call("UNLINK", "rk:" .. ARGV[1] .. ":partition:" .. i)
end

return 1
`;

// Produce message
export const PRODUCE_MESSAGE_LUA = `
if redis.call("EXISTS", KEYS[1]) == 0 then
  return nil
end

local offset = redis.call("INCR", KEYS[2]) - 1

redis.call(
  "XADD",
  KEYS[3],
  "*",
  "offset", tostring(offset),
  "key", ARGV[1],
  "value", ARGV[2],
  "headers", ARGV[3],
  "timestamp", ARGV[4]
)

return tostring(offset)
`;
