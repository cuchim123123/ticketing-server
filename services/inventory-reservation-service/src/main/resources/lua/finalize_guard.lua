-- Finalize customer unresolved reservation guard after authoritative booking confirmation (INV-012).
-- KEYS[1]: meta, KEYS[2]: guard, KEYS[3]: ops, KEYS[4]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: opId, ARGV[4]: customerId, ARGV[5]: reservationId, ARGV[6]: payloadHash

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local customerId = ARGV[4]
local reservationId = ARGV[5]
local payloadHash = ARGV[6]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existing = redis.call("HGET", KEYS[3], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

if redis.call("HGET", KEYS[2], customerId) == reservationId then
  redis.call("HDEL", KEYS[2], customerId)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[3], opId, tostring(seq))
redis.call("RPUSH", KEYS[4], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|FINALIZE_GUARD|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec) .. "|" .. reservationId)
return {"OK", "FINALIZED", tostring(seq), priorHash, endHash}
