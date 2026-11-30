-- Cross-lane escrow transfer destination credit (ADR-02): requires durable sourceDebitProof.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: quota, KEYS[5]: ops, KEYS[6]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: transferId, ARGV[4]: sourceDebitProof,
-- ARGV[5]: categoryId, ARGV[6]: offerId, ARGV[7]: sourceType, ARGV[8]: quantity, ARGV[9]: quotaQty, ARGV[10]: payloadHash

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local transferId = ARGV[3]
local debitProof = ARGV[4]
local catId = ARGV[5]
local offerId = ARGV[6]
local srcType = ARGV[7]
local qty = tonumber(ARGV[8])
local quotaQty = tonumber(ARGV[9])
local payloadHash = ARGV[10]

if not debitProof or debitProof == "" then
  return {"ERR", "MISSING_SOURCE_DEBIT_PROOF"}
end
if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local opKey = "XFER_CREDIT:" .. transferId
local existing = redis.call("HGET", KEYS[5], opKey)
if existing then
  return {"OK", "REPLAY", existing}
end

if srcType == "GENERAL" then
  redis.call("HINCRBY", KEYS[2], catId, qty)
elseif srcType == "DEDICATED" then
  redis.call("HINCRBY", KEYS[3], offerId, qty)
else
  return {"ERR", "INVALID_SOURCE_TYPE"}
end

if quotaQty and quotaQty > 0 then
  local rem = redis.call("HGET", KEYS[4], offerId)
  if rem and rem ~= "UNBOUNDED" then
    redis.call("HINCRBY", KEYS[4], offerId, quotaQty)
  end
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[5], opKey, tostring(expectedEpoch) .. ":" .. tostring(seq))
redis.call("RPUSH", KEYS[6], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|TRANSFER_DEST_CREDIT|" .. opKey .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
return {"OK", "CREDITED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
