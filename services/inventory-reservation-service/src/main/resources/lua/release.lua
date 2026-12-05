-- Exclusive unpaid release (PROVISIONAL/HELD -> RELEASED): requires durable releaseAuthorizationId proof.
-- Aggregates held totals per category, respects per-line dedicatedActive flag, restores quota ONLY if stillSellable,
-- decrements campaign + performance allowances, clears guard, updates :res_detail & :outbox atomically.
-- KEYS[1]: meta, KEYS[2]: general, KEYS[3]: dedicated, KEYS[4]: held, KEYS[5]: retired,
-- KEYS[6]: quota, KEYS[7]: allowance, KEYS[8]: guard, KEYS[9]: reservations, KEYS[10]: res_detail,
-- KEYS[11]: ops, KEYS[12]: outbox, KEYS[13]: policies
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: nowMs, ARGV[4]: opId, ARGV[5]: reservationId,
-- ARGV[6]: releaseAuthId, ARGV[7]: stillSellable ("1"/"0"), ARGV[8]: customerId, ARGV[9]: campaignId,
-- ARGV[10]: payloadHash, ARGV[11..N]: quads of (offerId, catId, srcType, qty)

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local opId = ARGV[4]
local reservationId = ARGV[5]
local releaseAuthId = ARGV[6]
local stillSellable = ARGV[7] == "1"
local customerId = ARGV[8]
local campaignId = ARGV[9]
local payloadHash = ARGV[10]

if not releaseAuthId or releaseAuthId == "" then
  return {"ERR", "MISSING_RELEASE_PROOF"}
end
if not expectedEpoch or not expectedOwner or expectedOwner == "" or not nowMs or not opId or opId == ""
   or not reservationId or reservationId == "" or not customerId or customerId == ""
   or not campaignId or campaignId == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if (#ARGV - 10) < 4 or ((#ARGV - 10) % 4) ~= 0 then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[11], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local res = redis.call("HGET", KEYS[9], reservationId)
if not res then
  return {"ERR", "RESERVATION_NOT_FOUND"}
end
if string.find(res, "|RELEASED", 1, true) then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  local curSeq = redis.call("HGET", KEYS[1], "seq") or "0"
  return {"OK", "REPLAY", tostring(expectedEpoch) .. "|" .. curSeq .. "|RELEASED", curAcked}
end
if string.find(res, "|COMMITTED", 1, true) or string.find(res, "|REFUNDED_", 1, true) then
  return {"ERR", "EXCLUSIVE_STATE_CONFLICT"}
end

-- Aggregate held totals by categoryId BEFORE any write
local lines = {}
local heldByCat = {}
local catOrder = {}
local totalQty = 0
for i = 11, #ARGV, 4 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local srcType = ARGV[i + 2]
  local qty = tonumber(ARGV[i + 3])
  if not offerId or offerId == "" or not catId or catId == ""
     or (srcType ~= "GENERAL" and srcType ~= "DEDICATED")
     or not qty or qty <= 0 or math.floor(qty) ~= qty then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
  local dedActive = false
  if srcType == "DEDICATED" then
    local rawPol = redis.call("HGET", KEYS[13], offerId)
    if rawPol and rawPol ~= "" then
      local pol = cjson.decode(rawPol)
      dedActive = pol ~= nil and pol["active"] == true
    end
  end
  totalQty = totalQty + qty
  if heldByCat[catId] == nil then
    heldByCat[catId] = 0
    table.insert(catOrder, catId)
  end
  heldByCat[catId] = heldByCat[catId] + qty
  table.insert(lines, {offerId, catId, srcType, qty, dedActive})
end

for _, catId in ipairs(catOrder) do
  if tonumber(redis.call("HGET", KEYS[4], catId) or "0") < heldByCat[catId] then
    return {"ERR", "CONSERVATION_VIOLATION"}
  end
end

-- Apply all release mutations atomically
for _, ln in ipairs(lines) do
  local offerId, catId, srcType, qty, dedActive = ln[1], ln[2], ln[3], ln[4], ln[5]
  redis.call("HINCRBY", KEYS[4], catId, -qty)
  if stillSellable then
    if srcType == "DEDICATED" and dedActive then
      redis.call("HINCRBY", KEYS[3], offerId, qty)
    else
      redis.call("HINCRBY", KEYS[2], catId, qty)
    end
    local remQ = redis.call("HGET", KEYS[6], offerId)
    if remQ and remQ ~= "UNBOUNDED" then
      redis.call("HINCRBY", KEYS[6], offerId, qty)
    end
  else
    redis.call("HINCRBY", KEYS[5], catId, qty)
  end
end

local campAllowKey = campaignId .. ":" .. customerId
local perfAllowKey = "PERF:" .. customerId
local curCamp = tonumber(redis.call("HGET", KEYS[7], campAllowKey) or "0")
local curPerf = tonumber(redis.call("HGET", KEYS[7], perfAllowKey) or "0")
redis.call("HSET", KEYS[7], campAllowKey, tostring(math.max(0, curCamp - totalQty)))
redis.call("HSET", KEYS[7], perfAllowKey, tostring(math.max(0, curPerf - totalQty)))

local curGuard = redis.call("HGET", KEYS[8], customerId)
if curGuard == reservationId then
  redis.call("HDEL", KEYS[8], customerId)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local updated = string.gsub(res, "|PROVISIONAL$", "|RELEASED")
updated = string.gsub(updated, "|HELD$", "|RELEASED")
redis.call("HSET", KEYS[9], reservationId, updated)

local detailJson = "{}"
local existingDetail = redis.call("HGET", KEYS[10], reservationId)
if existingDetail then
  local snap = cjson.decode(existingDetail)
  snap["status"] = "RELEASED"
  detailJson = cjson.encode(snap)
  redis.call("HSET", KEYS[10], reservationId, detailJson)
end

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|RELEASED"
redis.call("HSET", KEYS[11], opId, opValue)

local releaseMutType = stillSellable and "RELEASE" or "RELEASE_RETIRE"
local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = releaseMutType,
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  reservationId = reservationId,
  detailJson = detailJson
})
redis.call("HSET", KEYS[12], tostring(seq), outboxJson)

return {"OK", "RELEASED", tostring(expectedEpoch), tostring(seq), priorHash, endHash}
