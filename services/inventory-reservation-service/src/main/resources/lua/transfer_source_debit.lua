-- Cross-lane escrow transfer source debit (ADR-02): moves available G/D (and optional quota) to T (in-transit) with durable proof.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: transit, KEYS[5]: quota, KEYS[6]: ops, KEYS[7]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: transferId, ARGV[4]: categoryId, ARGV[5]: offerId,
-- ARGV[6]: sourceType (GENERAL|DEDICATED), ARGV[7]: quantity, ARGV[8]: quotaQty, ARGV[9]: payloadHash

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local transferId = ARGV[3]
local catId = ARGV[4]
local offerId = ARGV[5]
local srcType = ARGV[6]
local qty = tonumber(ARGV[7])
local quotaQty = tonumber(ARGV[8])
local payloadHash = ARGV[9]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local opKey = "XFER_DEBIT:" .. transferId
local existing = redis.call("HGET", KEYS[6], opKey)
if existing then
  return {"OK", "REPLAY", existing}
end

if not qty or qty <= 0 then
  return {"ERR", "INVALID_QUANTITY"}
end

if srcType == "GENERAL" then
  if tonumber(redis.call("HGET", KEYS[2], catId) or "0") < qty then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
  redis.call("HINCRBY", KEYS[2], catId, -qty)
elseif srcType == "DEDICATED" then
  if tonumber(redis.call("HGET", KEYS[3], offerId) or "0") < qty then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
  redis.call("HINCRBY", KEYS[3], offerId, -qty)
else
  return {"ERR", "INVALID_SOURCE_TYPE"}
end

if quotaQty and quotaQty > 0 then
  local rem = redis.call("HGET", KEYS[5], offerId)
  if rem and rem ~= "UNBOUNDED" then
    if tonumber(rem) < quotaQty then
      return {"ERR", "OFFER_CAP_EXCEEDED"}
    end
    redis.call("HINCRBY", KEYS[5], offerId, -quotaQty)
  end
end

redis.call("HINCRBY", KEYS[4], catId, qty)

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[6], opKey, tostring(expectedEpoch) .. ":" .. tostring(seq))
redis.call("RPUSH", KEYS[7], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|TRANSFER_SOURCE_DEBIT|" .. opKey .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
return {"OK", "DEBITED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
