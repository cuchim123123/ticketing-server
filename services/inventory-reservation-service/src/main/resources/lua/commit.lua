-- Exclusive commit (PROVISIONAL/HELD -> COMMITTED): H -= qty, S += qty, updates :res_detail & :outbox atomically.
-- KEYS[1]: meta, KEYS[2]: held, KEYS[3]: sold, KEYS[4]: reservations, KEYS[5]: res_detail, KEYS[6]: ops, KEYS[7]: outbox
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: reservationId,
-- ARGV[6]: payloadHash, ARGV[7..N]: pairs of (categoryId, qty)

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local reservationId = ARGV[5]
local payloadHash = ARGV[6]

if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not reservationId or reservationId == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if (#ARGV - 6) < 2 or ((#ARGV - 6) % 2) ~= 0 then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[6], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local res = redis.call("HGET", KEYS[4], reservationId)
if not res then
  return {"ERR", "RESERVATION_NOT_FOUND"}
end
if string.find(res, "|COMMITTED", 1, true) then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  local curSeq = redis.call("HGET", KEYS[1], "seq") or "0"
  return {"OK", "REPLAY", tostring(expectedEpoch) .. "|" .. curSeq .. "|COMMITTED", curAcked}
end
if string.find(res, "|RELEASED", 1, true) or string.find(res, "|REFUNDED_", 1, true) then
  return {"ERR", "EXCLUSIVE_STATE_CONFLICT"}
end

-- Aggregate by categoryId BEFORE checking held stock
local catTotals = {}
local catOrder = {}
for i = 7, #ARGV, 2 do
  local catId = ARGV[i]
  local qty = tonumber(ARGV[i + 1])
  if not catId or catId == "" or not qty or qty <= 0 or math.floor(qty) ~= qty then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
  if catTotals[catId] == nil then
    catTotals[catId] = 0
    table.insert(catOrder, catId)
  end
  catTotals[catId] = catTotals[catId] + qty
end

for _, catId in ipairs(catOrder) do
  if tonumber(redis.call("HGET", KEYS[2], catId) or "0") < catTotals[catId] then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
end

for _, catId in ipairs(catOrder) do
  local q = catTotals[catId]
  redis.call("HINCRBY", KEYS[2], catId, -q)
  redis.call("HINCRBY", KEYS[3], catId, q)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local updated = string.gsub(res, "|PROVISIONAL$", "|COMMITTED")
updated = string.gsub(updated, "|HELD$", "|COMMITTED")
redis.call("HSET", KEYS[4], reservationId, updated)

local detailJson = "{}"
local existingDetail = redis.call("HGET", KEYS[5], reservationId)
if existingDetail then
  local snap = cjson.decode(existingDetail)
  snap["status"] = "COMMITTED"
  detailJson = cjson.encode(snap)
  redis.call("HSET", KEYS[5], reservationId, detailJson)
end

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|COMMITTED"
redis.call("HSET", KEYS[6], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "COMMIT",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  reservationId = reservationId,
  detailJson = detailJson
})
redis.call("HSET", KEYS[7], tostring(seq), outboxJson)

return {"OK", "COMMITTED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
