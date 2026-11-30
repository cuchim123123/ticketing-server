-- Exclusive unpaid release (PROVISIONAL/HELD -> RELEASED) requiring durable releaseAuthorizationId proof.
-- Returns held stock to original active source (or GENERAL if dedicated closed and still sellable; else RETIRED X).
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: held, KEYS[5]: retired,
-- KEYS[6]: quota, KEYS[7]: allowance, KEYS[8]: guard, KEYS[9]: reservations, KEYS[10]: ops, KEYS[11]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: operationId, ARGV[4]: reservationId,
-- ARGV[5]: releaseAuthId, ARGV[6]: customerId, ARGV[7]: campaignId, ARGV[8]: stillSellable ("1"/"0"),
-- ARGV[9]: dedicatedStillActive ("1"/"0"), ARGV[10]: payloadHash,
-- ARGV[11..N]: quads of (offerId, categoryId, sourceType, qty)

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local reservationId = ARGV[4]
local releaseAuthId = ARGV[5]
local customerId = ARGV[6]
local campaignId = ARGV[7]
local stillSellable = ARGV[8] == "1"
local dedicatedActive = ARGV[9] == "1"
local payloadHash = ARGV[10]

if not releaseAuthId or releaseAuthId == "" then
  return {"ERR", "MISSING_RELEASE_PROOF"}
end
if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[10], opId)
if existingOp then
  return {"OK", "REPLAY", existingOp}
end

local res = redis.call("HGET", KEYS[9], reservationId)
if not res then
  return {"ERR", "RESERVATION_NOT_FOUND"}
end
if string.find(res, "|RELEASED", 1, true) then
  return {"OK", "REPLAY", res}
end
if string.find(res, "|COMMITTED", 1, true) then
  return {"ERR", "EXCLUSIVE_STATE_CONFLICT"}
end

local totalQty = 0
for i = 11, #ARGV, 4 do
  local catId = ARGV[i + 1]
  local qty = tonumber(ARGV[i + 3])
  if not qty or qty <= 0 or tonumber(redis.call("HGET", KEYS[4], catId) or "0") < qty then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
  totalQty = totalQty + qty
end

for i = 11, #ARGV, 4 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local srcType = ARGV[i + 2]
  local qty = tonumber(ARGV[i + 3])
  redis.call("HINCRBY", KEYS[4], catId, -qty)
  if not stillSellable then
    redis.call("HINCRBY", KEYS[5], catId, qty)
  elseif srcType == "DEDICATED" and dedicatedActive then
    redis.call("HINCRBY", KEYS[3], offerId, qty)
  else
    redis.call("HINCRBY", KEYS[2], catId, qty)
  end
  local remQuotaRaw = redis.call("HGET", KEYS[6], offerId)
  if remQuotaRaw and remQuotaRaw ~= "UNBOUNDED" then
    redis.call("HINCRBY", KEYS[6], offerId, qty)
  end
end

local allowanceKey = campaignId .. ":" .. customerId
local curAllow = tonumber(redis.call("HGET", KEYS[7], allowanceKey) or "0")
redis.call("HSET", KEYS[7], allowanceKey, tostring(math.max(0, curAllow - totalQty)))
if redis.call("HGET", KEYS[8], customerId) == reservationId then
  redis.call("HDEL", KEYS[8], customerId)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))

local updated = string.gsub(res, "|PROVISIONAL$", "|RELEASED")
updated = string.gsub(updated, "|HELD$", "|RELEASED")
redis.call("HSET", KEYS[9], reservationId, updated)
redis.call("HSET", KEYS[10], opId, tostring(seq))
redis.call("RPUSH", KEYS[11], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|RELEASE|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec) .. "|" .. reservationId)
return {"OK", "RELEASED", tostring(seq), priorHash, endHash}
