-- Initialize lane capacity atomically within one hash slot {perf:<performanceId>:lane:<laneId>}.
-- KEYS[1]: lane meta hash         {perf:P:lane:L}:meta
-- KEYS[2]: general stock hash     {perf:P:lane:L}:stock:general
-- KEYS[3]: dedicated stock hash   {perf:P:lane:L}:stock:dedicated
-- KEYS[4]: held stock hash        {perf:P:lane:L}:stock:held
-- KEYS[5]: sold stock hash        {perf:P:lane:L}:stock:sold
-- KEYS[6]: retired stock hash     {perf:P:lane:L}:stock:retired
-- KEYS[7]: in-transit stock hash  {perf:P:lane:L}:stock:transit
-- KEYS[8]: operations dedupe hash {perf:P:lane:L}:ops
-- KEYS[9]: pending handoff list   {perf:P:lane:L}:pending
-- ARGV[1]: operationId, ARGV[2]: epoch, ARGV[3]: nowEpochSec, ARGV[4]: payloadHash,
-- ARGV[5..N]: pairs of (categoryId, initialGeneralCapacity)

local opId = ARGV[1]
local epoch = tonumber(ARGV[2])
local nowSec = tonumber(ARGV[3])
local payloadHash = ARGV[4]

if not opId or opId == "" or not epoch or epoch < 1 or not nowSec then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local existing = redis.call("HGET", KEYS[8], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

if (#ARGV - 4) < 2 or ((#ARGV - 4) % 2) ~= 0 then
  return {"ERR", "INVALID_CATEGORY_CAPACITY_PAIRS"}
end

for i = 5, #ARGV, 2 do
  local cap = tonumber(ARGV[i + 1])
  if not cap or cap < 0 then
    return {"ERR", "NEGATIVE_CAPACITY"}
  end
end

local status = redis.call("HGET", KEYS[1], "status")
if status and status ~= "" and status ~= "ACTIVE" then
  return {"ERR", "LANE_NOT_ACTIVE"}
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(epoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "status", "ACTIVE",
  "epoch", tostring(epoch),
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowSec))

for i = 5, #ARGV, 2 do
  local catId = ARGV[i]
  local cap = tonumber(ARGV[i + 1])
  redis.call("HSET", KEYS[2], catId, tostring(cap))
  redis.call("HSETNX", KEYS[4], catId, "0")
  redis.call("HSETNX", KEYS[5], catId, "0")
  redis.call("HSETNX", KEYS[6], catId, "0")
  redis.call("HSETNX", KEYS[7], catId, "0")
end

local record = tostring(epoch) .. "|" .. tostring(seq) .. "|INIT_CAPACITY|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec)
redis.call("RPUSH", KEYS[9], record)
redis.call("HSET", KEYS[8], opId, tostring(seq))
return {"OK", "APPLIED", tostring(seq), priorHash, endHash}
