-- Exclusive commit (PROVISIONAL/HELD -> COMMITTED): H -= qty, S += qty.
-- KEYS[1]: meta, KEYS[2]: held, KEYS[3]: sold, KEYS[4]: reservations, KEYS[5]: ops, KEYS[6]: pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec, ARGV[3]: operationId, ARGV[4]: reservationId, ARGV[5]: payloadHash,
-- ARGV[6..N]: pairs of (categoryId, qty)

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local opId = ARGV[3]
local reservationId = ARGV[4]
local payloadHash = ARGV[5]

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE"
   or tonumber(redis.call("HGET", KEYS[1], "epoch") or "0") ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[5], opId)
if existingOp then
  return {"OK", "REPLAY", existingOp}
end

local res = redis.call("HGET", KEYS[4], reservationId)
if not res then
  return {"ERR", "RESERVATION_NOT_FOUND"}
end
if string.find(res, "|COMMITTED", 1, true) then
  return {"OK", "REPLAY", res}
end
if string.find(res, "|RELEASED", 1, true) then
  return {"ERR", "EXCLUSIVE_STATE_CONFLICT"}
end

for i = 6, #ARGV, 2 do
  local catId = ARGV[i]
  local qty = tonumber(ARGV[i + 1])
  if not qty or qty <= 0 or tonumber(redis.call("HGET", KEYS[2], catId) or "0") < qty then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
end

for i = 6, #ARGV, 2 do
  local catId = ARGV[i]
  local qty = tonumber(ARGV[i + 1])
  redis.call("HINCRBY", KEYS[2], catId, -qty)
  redis.call("HINCRBY", KEYS[3], catId, qty)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))

local updated = string.gsub(res, "|PROVISIONAL$", "|COMMITTED")
updated = string.gsub(updated, "|HELD$", "|COMMITTED")
redis.call("HSET", KEYS[4], reservationId, updated)
redis.call("HSET", KEYS[5], opId, tostring(seq))
redis.call("RPUSH", KEYS[6], tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|COMMIT|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec) .. "|" .. reservationId)
return {"OK", "COMMITTED", tostring(seq), priorHash, endHash}
