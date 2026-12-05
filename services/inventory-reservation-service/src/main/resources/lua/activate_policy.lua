-- Activate effective offer policy on lane with lane-split quota cap, offer->category mapping, and atomic outbox write.
-- KEYS[1]: meta, KEYS[2]: policies, KEYS[3]: quota, KEYS[4]: offer_cat, KEYS[5]: ops, KEYS[6]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: offerId, ARGV[6]: catId,
-- ARGV[7]: policyJson, ARGV[8]: laneQuotaCap ("" for unbounded), ARGV[9]: payloadHash, ARGV[10]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local offerId = ARGV[5]
local catId = ARGV[6]
local policyJson = ARGV[7]
local laneQuotaCapRaw = ARGV[8]
local payloadHash = ARGV[9]
local detailJson = ARGV[10]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not offerId or offerId == "" or not catId or catId == "" or not policyJson or policyJson == "" then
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

local capVal = nil
if laneQuotaCapRaw and laneQuotaCapRaw ~= "" then
  capVal = tonumber(laneQuotaCapRaw)
  if not capVal or capVal < 0 or math.floor(capVal) ~= capVal then
    return {"ERR", "INVALID_REQUEST"}
  end
end

redis.call("HSET", KEYS[2], offerId, policyJson)
redis.call("HSET", KEYS[4], offerId, catId)
if capVal ~= nil then
  if redis.call("HEXISTS", KEYS[3], offerId) == 0 then
    redis.call("HSET", KEYS[3], offerId, tostring(capVal))
  end
else
  if redis.call("HEXISTS", KEYS[3], offerId) == 0 then
    redis.call("HSET", KEYS[3], offerId, "UNBOUNDED")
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

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|ACTIVATED"
redis.call("HSET", KEYS[5], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "ACTIVATE_POLICY",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[6], tostring(seq), outboxJson)

return {"OK", "ACTIVATED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
