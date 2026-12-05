-- Cross-lane escrow transfer source debit (ADR-02): validates ALL stock and quota preconditions BEFORE ANY WRITE,
-- then moves G/D -> T (in-transit) and writes atomic outbox record.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: transit, KEYS[5]: quota, KEYS[6]: ops, KEYS[7]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: transferId, ARGV[5]: categoryId,
-- ARGV[6]: offerId, ARGV[7]: sourceType (GENERAL|DEDICATED), ARGV[8]: quantity, ARGV[9]: quotaQty,
-- ARGV[10]: payloadHash, ARGV[11]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local transferId = ARGV[4]
local catId = ARGV[5]
local offerId = ARGV[6]
local srcType = ARGV[7]
local qty = tonumber(ARGV[8])
local quotaQty = tonumber(ARGV[9])
local payloadHash = ARGV[10]
local detailJson = ARGV[11]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs
   or not transferId or transferId == "" or not catId or catId == ""
   or not qty or qty <= 0 or math.floor(qty) ~= qty
   or not quotaQty or quotaQty < 0 or math.floor(quotaQty) ~= quotaQty then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if srcType ~= "GENERAL" and srcType ~= "DEDICATED" then
  return {"ERR", "INVALID_SOURCE_TYPE"}
end
if srcType == "DEDICATED" and (not offerId or offerId == "") then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local opKey = "XFER_DEBIT:" .. transferId
local existing = redis.call("HGET", KEYS[6], opKey)
if existing then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existing, curAcked}
end

-- Validate BOTH stock AND quota BEFORE ANY WRITE!
if srcType == "GENERAL" then
  if tonumber(redis.call("HGET", KEYS[2], catId) or "0") < qty then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
else
  if tonumber(redis.call("HGET", KEYS[3], offerId) or "0") < qty then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
end

local decrementQuota = false
if quotaQty > 0 and offerId and offerId ~= "" then
  local rem = redis.call("HGET", KEYS[5], offerId)
  if rem and rem ~= "UNBOUNDED" then
    local remNum = tonumber(rem)
    if not remNum or remNum < quotaQty then
      return {"ERR", "OFFER_CAP_EXCEEDED"}
    end
    decrementQuota = true
  end
end

-- All validations passed -> mutate atomically
if srcType == "GENERAL" then
  redis.call("HINCRBY", KEYS[2], catId, -qty)
else
  redis.call("HINCRBY", KEYS[3], offerId, -qty)
end
if decrementQuota then
  redis.call("HINCRBY", KEYS[5], offerId, -quotaQty)
end
redis.call("HINCRBY", KEYS[4], catId, qty)

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|DEBITED"
redis.call("HSET", KEYS[6], opKey, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opKey,
  mutationType = "TRANSFER_SOURCE_DEBIT",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[7], tostring(seq), outboxJson)

return {"OK", "DEBITED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
