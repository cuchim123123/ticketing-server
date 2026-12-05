-- Prepare dedicated allocation (G -> D) and optional offer quota cap with ALL validations BEFORE any write.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: quota, KEYS[5]: offer_cat, KEYS[6]: ops, KEYS[7]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: catId, ARGV[6]: offerId,
-- ARGV[7]: dedicatedDelta, ARGV[8]: quotaCap ("" for unbounded), ARGV[9]: payloadHash, ARGV[10]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local catId = ARGV[5]
local offerId = ARGV[6]
local dedicatedDelta = tonumber(ARGV[7])
local quotaCapRaw = ARGV[8]
local payloadHash = ARGV[9]
local detailJson = ARGV[10]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not catId or catId == "" or not offerId or offerId == "" or not dedicatedDelta
   or dedicatedDelta < 0 or math.floor(dedicatedDelta) ~= dedicatedDelta then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[6], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

-- Validate ALL preconditions BEFORE any write
local capVal = nil
if quotaCapRaw and quotaCapRaw ~= "" then
  capVal = tonumber(quotaCapRaw)
  if not capVal or capVal < 0 or math.floor(capVal) ~= capVal then
    return {"ERR", "INVALID_REQUEST"}
  end
end

if dedicatedDelta > 0 then
  local genAvail = tonumber(redis.call("HGET", KEYS[2], catId) or "0")
  if genAvail < dedicatedDelta then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
end

-- All validations passed -> apply mutations atomically
if dedicatedDelta > 0 then
  redis.call("HINCRBY", KEYS[2], catId, -dedicatedDelta)
  redis.call("HINCRBY", KEYS[3], offerId, dedicatedDelta)
end
redis.call("HSET", KEYS[5], offerId, catId)

if capVal ~= nil then
  redis.call("HSET", KEYS[4], offerId, tostring(capVal))
else
  redis.call("HSET", KEYS[4], offerId, "UNBOUNDED")
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|PREPARED"
redis.call("HSET", KEYS[6], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "PREPARE_ALLOCATION",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[7], tostring(seq), outboxJson)

return {"OK", "PREPARED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
