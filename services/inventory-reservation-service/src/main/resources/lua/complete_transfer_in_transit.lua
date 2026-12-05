-- Fenced, journaled settlement of source lane in-transit bucket after destination credit is durable:
-- Atomically decrements T -= qty and effectiveCapacity C -= qty, and writes atomic outbox record.
-- KEYS[1]: meta, KEYS[2]: capacity (C), KEYS[3]: transit (T), KEYS[4]: ops, KEYS[5]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: transferId,
-- ARGV[5]: categoryId, ARGV[6]: qty, ARGV[7]: payloadHash, ARGV[8]: detailJson

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local transferId = ARGV[4]
local catId = ARGV[5]
local qty = tonumber(ARGV[6])
local payloadHash = ARGV[7]
local detailJson = ARGV[8]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs
   or not transferId or transferId == "" or not catId or catId == ""
   or not qty or qty <= 0 or math.floor(qty) ~= qty then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local opKey = "XFER_COMPLETE:" .. transferId
local existing = redis.call("HGET", KEYS[4], opKey)
if existing then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existing, curAcked}
end

local curTransit = tonumber(redis.call("HGET", KEYS[3], catId) or "0")
local curCap = tonumber(redis.call("HGET", KEYS[2], catId) or "0")
if curTransit < qty or curCap < qty then
  return {"ERR", "CONSERVATION_VIOLATION"}
end

redis.call("HINCRBY", KEYS[3], catId, -qty)
redis.call("HINCRBY", KEYS[2], catId, -qty)

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|COMPLETED"
redis.call("HSET", KEYS[4], opKey, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opKey,
  mutationType = "COMPLETE_TRANSFER_IN_TRANSIT",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[5], tostring(seq), outboxJson)

return {"OK", "COMPLETED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
