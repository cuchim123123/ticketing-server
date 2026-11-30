-- Early terminal campaign closure: reclaims uncommitted DEDICATED stock (D -> G), leaves H and S intact.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: ops, KEYS[5]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: opId, ARGV[4]: payloadHash,
-- ARGV[5..N]: pairs of (offerId, categoryId)

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local payloadHash = ARGV[4]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existing = redis.call("HGET", KEYS[4], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

local reclaimedTotal = 0
for i = 5, #ARGV, 2 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local availD = tonumber(redis.call("HGET", KEYS[3], offerId) or "0")
  if availD > 0 then
    redis.call("HSET", KEYS[3], offerId, "0")
    redis.call("HINCRBY", KEYS[2], catId, availD)
    reclaimedTotal = reclaimedTotal + availD
  end
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[4], opId, tostring(reclaimedTotal))
redis.call("RPUSH", KEYS[5], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|CLOSE_CAMPAIGN|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
return {"OK", "CLOSED", tostring(reclaimedTotal), tostring(seq), priorHash, endHash}
