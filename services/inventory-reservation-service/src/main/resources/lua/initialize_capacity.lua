-- Initialize lane effective capacity C and general stock G with epoch/owner fencing and atomic outbox write.
-- Never overwrites an already-initialized lane (idempotent replay by opId only).
-- KEYS[1]: meta, KEYS[2]: capacity (C), KEYS[3]: general (G), KEYS[4]: ops, KEYS[5]: outbox
-- ARGV[1]: epoch, ARGV[2]: ownerInstanceId, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: payloadHash,
-- ARGV[6]: detailJson, ARGV[7..N]: pairs of (categoryId, capacityInt)

local epoch = tonumber(ARGV[1])
local owner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local payloadHash = ARGV[5]
local detailJson = ARGV[6]

if not epoch or epoch < 1 or not owner or owner == "" or not nowMs or not opId or opId == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if (#ARGV - 6) < 2 or ((#ARGV - 6) % 2) ~= 0 then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local existingOp = redis.call("HGET", KEYS[4], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local existingStatus = redis.call("HGET", KEYS[1], "status")
if existingStatus then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local caps = {}
for i = 7, #ARGV, 2 do
  local catId = ARGV[i]
  local cap = tonumber(ARGV[i + 1])
  if not catId or catId == "" or not cap or cap < 0 or math.floor(cap) ~= cap then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
  caps[catId] = cap
end

for catId, cap in pairs(caps) do
  redis.call("HSET", KEYS[2], catId, tostring(cap))
  redis.call("HSET", KEYS[3], catId, tostring(cap))
end

local seq = 1
local priorHash = "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(epoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "status", "ACTIVE",
  "epoch", tostring(epoch),
  "owner", owner,
  "seq", tostring(seq),
  "ackedSeq", "0",
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(epoch) .. "|" .. tostring(seq) .. "|INITIALIZED"
redis.call("HSET", KEYS[4], opId, opValue)

local outboxJson = cjson.encode({
  epoch = epoch,
  sequence = seq,
  ownerInstanceId = owner,
  operationId = opId,
  mutationType = "INIT_CAPACITY",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[5], tostring(seq), outboxJson)

return {"OK", "INITIALIZED", tostring(epoch), tostring(seq), priorHash, endHash}
