-- Early terminal campaign closure: atomically reclaims uncommitted DEDICATED stock (D -> G),
-- deactivates matching campaign offers inside :policies, and writes outbox record.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: policies, KEYS[5]: ops, KEYS[6]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: campaignId,
-- ARGV[6]: payloadHash, ARGV[7]: detailJson, ARGV[8..N]: triples of (offerId, categoryId, deactivatedPolicyJson)

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local campaignId = ARGV[5]
local payloadHash = ARGV[6]
local detailJson = ARGV[7]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not campaignId or campaignId == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if ((#ARGV - 7) % 3) ~= 0 then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[5], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local reclaimedTotal = 0
for i = 8, #ARGV, 3 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local deactivatedJson = ARGV[i + 2]
  local availD = tonumber(redis.call("HGET", KEYS[3], offerId) or "0")
  if availD > 0 then
    redis.call("HSET", KEYS[3], offerId, "0")
    redis.call("HINCRBY", KEYS[2], catId, availD)
    reclaimedTotal = reclaimedTotal + availD
  end
  if deactivatedJson and deactivatedJson ~= "" then
    redis.call("HSET", KEYS[4], offerId, deactivatedJson)
  end
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|CLOSED"
redis.call("HSET", KEYS[5], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "CLOSE_CAMPAIGN",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[6], tostring(seq), outboxJson)

return {"OK", "CLOSED", tostring(expectedEpoch), tostring(seq), tostring(reclaimedTotal), priorHash, endHash}
