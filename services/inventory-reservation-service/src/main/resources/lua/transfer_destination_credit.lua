-- Cross-lane escrow transfer destination credit (ADR-02): requires durable sourceDebitProof,
-- strictly validates qty > 0, increments C + G/D + quota, records offer_cat, and writes atomic outbox record.
-- KEYS[1]: meta, KEYS[2]: capacity (C), KEYS[3]: general, KEYS[4]: dedicated, KEYS[5]: quota,
-- KEYS[6]: offer_cat, KEYS[7]: ops, KEYS[8]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: transferId, ARGV[5]: sourceDebitProof,
-- ARGV[6]: categoryId, ARGV[7]: offerId, ARGV[8]: sourceType, ARGV[9]: qty, ARGV[10]: quotaQty,
-- ARGV[11]: payloadHash, ARGV[12]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local transferId = ARGV[4]
local debitProof = ARGV[5]
local catId = ARGV[6]
local offerId = ARGV[7]
local srcType = ARGV[8]
local qty = tonumber(ARGV[9])
local quotaQty = tonumber(ARGV[10])
local payloadHash = ARGV[11]
local detailJson = ARGV[12]

if not debitProof or debitProof == "" then
  return {"ERR", "MISSING_SOURCE_DEBIT_PROOF"}
end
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

local opKey = "XFER_CREDIT:" .. transferId
local existing = redis.call("HGET", KEYS[7], opKey)
if existing then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existing, curAcked}
end

redis.call("HINCRBY", KEYS[2], catId, qty)
if srcType == "GENERAL" then
  redis.call("HINCRBY", KEYS[3], catId, qty)
else
  redis.call("HINCRBY", KEYS[4], offerId, qty)
  redis.call("HSET", KEYS[6], offerId, catId)
end

if quotaQty > 0 and offerId and offerId ~= "" then
  local rem = redis.call("HGET", KEYS[5], offerId)
  if rem and rem ~= "UNBOUNDED" then
    redis.call("HINCRBY", KEYS[5], offerId, quotaQty)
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

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|CREDITED"
redis.call("HSET", KEYS[7], opKey, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opKey,
  mutationType = "TRANSFER_DEST_CREDIT",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[8], tostring(seq), outboxJson)

return {"OK", "CREDITED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
