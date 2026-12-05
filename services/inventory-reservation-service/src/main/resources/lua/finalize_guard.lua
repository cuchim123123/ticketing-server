-- Idempotent finalization of one-unresolved-reservation guard ONLY after terminal reservation disposition.
-- KEYS[1]: meta, KEYS[2]: guard, KEYS[3]: reservations, KEYS[4]: ops, KEYS[5]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: customerId,
-- ARGV[6]: reservationId, ARGV[7]: payloadHash, ARGV[8]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local customerId = ARGV[5]
local reservationId = ARGV[6]
local payloadHash = ARGV[7]
local detailJson = ARGV[8]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not customerId or customerId == "" or not reservationId or reservationId == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[4], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local res = redis.call("HGET", KEYS[3], reservationId)
if not res then
  return {"ERR", "RESERVATION_NOT_FOUND"}
end
if string.find(res, "|PROVISIONAL", 1, true) or string.find(res, "|HELD", 1, true) then
  return {"ERR", "EXCLUSIVE_STATE_CONFLICT"}
end

local curGuard = redis.call("HGET", KEYS[2], customerId)
if curGuard == reservationId then
  redis.call("HDEL", KEYS[2], customerId)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|FINALIZED"
redis.call("HSET", KEYS[4], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "FINALIZE_GUARD",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  reservationId = reservationId,
  detailJson = detailJson
})
redis.call("HSET", KEYS[5], tostring(seq), outboxJson)

return {"OK", "FINALIZED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
