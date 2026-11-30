-- Prepare dedicated allocation from general stock (G -> D) and set offer quota cap without activating sale.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: quota, KEYS[5]: ops, KEYS[6]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: opId, ARGV[4]: categoryId, ARGV[5]: offerId,
-- ARGV[6]: dedicatedDelta (can be 0 for GENERAL offer), ARGV[7]: quotaCap ("UNBOUNDED" or integer >= 0), ARGV[8]: payloadHash

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local catId = ARGV[4]
local offerId = ARGV[5]
local dedicatedDelta = tonumber(ARGV[6])
local quotaCap = ARGV[7]
local payloadHash = ARGV[8]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existing = redis.call("HGET", KEYS[5], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

if dedicatedDelta > 0 then
  local availG = tonumber(redis.call("HGET", KEYS[2], catId) or "0")
  if availG < dedicatedDelta then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
  redis.call("HINCRBY", KEYS[2], catId, -dedicatedDelta)
  redis.call("HINCRBY", KEYS[3], offerId, dedicatedDelta)
elseif dedicatedDelta < 0 then
  local reclaim = -dedicatedDelta
  local availD = tonumber(redis.call("HGET", KEYS[3], offerId) or "0")
  if availD < reclaim then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
  redis.call("HINCRBY", KEYS[3], offerId, -reclaim)
  redis.call("HINCRBY", KEYS[2], catId, reclaim)
end

if quotaCap == "UNBOUNDED" then
  redis.call("HSET", KEYS[4], offerId, "UNBOUNDED")
else
  local q = tonumber(quotaCap)
  if not q or q < 0 then
    return {"ERR", "INVALID_QUOTA"}
  end
  redis.call("HSET", KEYS[4], offerId, tostring(q))
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[5], opId, tostring(seq))
redis.call("RPUSH", KEYS[6], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|PREPARE_ALLOCATION|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
return {"OK", "PREPARED", tostring(seq), priorHash, endHash}
