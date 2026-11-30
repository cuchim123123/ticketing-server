-- Post-verified-full-refund restoration or retirement (INV-016):
-- Moves SOLD -> GENERAL/DEDICATED if resellable, else SOLD -> RETIRED (X).
-- Restores quota/customer allowance ONLY when eligibleForResale == "1" (non-resellable paid refund stays chargeable!).
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: sold, KEYS[5]: retired,
-- KEYS[6]: quota, KEYS[7]: allowance, KEYS[8]: reservations, KEYS[9]: ops, KEYS[10]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: opId, ARGV[4]: reservationId, ARGV[5]: customerId,
-- ARGV[6]: campaignId, ARGV[7]: eligibleForResale ("1"/"0"), ARGV[8]: dedicatedActive ("1"/"0"), ARGV[9]: payloadHash,
-- ARGV[10..N]: quads of (offerId, categoryId, sourceType, qty)

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local reservationId = ARGV[4]
local customerId = ARGV[5]
local campaignId = ARGV[6]
local resellable = ARGV[7] == "1"
local dedicatedActive = ARGV[8] == "1"
local payloadHash = ARGV[9]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existing = redis.call("HGET", KEYS[9], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

local totalQty = 0
for i = 10, #ARGV, 4 do
  local catId = ARGV[i + 1]
  local qty = tonumber(ARGV[i + 3])
  if not qty or qty <= 0 or tonumber(redis.call("HGET", KEYS[4], catId) or "0") < qty then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
  totalQty = totalQty + qty
end

for i = 10, #ARGV, 4 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local srcType = ARGV[i + 2]
  local qty = tonumber(ARGV[i + 3])
  redis.call("HINCRBY", KEYS[4], catId, -qty)
  if not resellable then
    redis.call("HINCRBY", KEYS[5], catId, qty)
  elseif srcType == "DEDICATED" and dedicatedActive then
    redis.call("HINCRBY", KEYS[3], offerId, qty)
  else
    redis.call("HINCRBY", KEYS[2], catId, qty)
  end
  if resellable then
    local remQuota = redis.call("HGET", KEYS[6], offerId)
    if remQuota and remQuota ~= "UNBOUNDED" then
      redis.call("HINCRBY", KEYS[6], offerId, qty)
    end
  end
end

if resellable then
  local allowanceKey = campaignId .. ":" .. customerId
  local curAllow = tonumber(redis.call("HGET", KEYS[7], allowanceKey) or "0")
  redis.call("HSET", KEYS[7], allowanceKey, tostring(math.max(0, curAllow - totalQty)))
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
local mType = resellable and "RESTORE" or "RETIRE"
redis.call("HSET", KEYS[9], opId, mType .. ":" .. tostring(seq))
redis.call("RPUSH", KEYS[10], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. mType .. "|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec) .. "|" .. reservationId)
return {"OK", mType, tostring(seq), priorHash, endHash}
