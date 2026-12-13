-- Atomic multi-category all-or-none reservation within co-located lane {perf:P:lane:L}.
-- Enforces ADR-01/02: owner+epoch fencing, millisecond cutoff precision, aggregated basket demand
-- across repeated offers and shared stock sources, campaign + performance customer ceilings,
-- one unresolved guard, permit binding, idempotency, and atomic transactional outbox write.
-- KEYS[1]:  meta hash           {perf:P:lane:L}:meta
-- KEYS[2]:  general stock       {perf:P:lane:L}:stock:general
-- KEYS[3]:  dedicated stock     {perf:P:lane:L}:stock:dedicated
-- KEYS[4]:  held stock          {perf:P:lane:L}:stock:held
-- KEYS[5]:  offer quota         {perf:P:lane:L}:quota
-- KEYS[6]:  customer allowance  {perf:P:lane:L}:allowance
-- KEYS[7]:  unresolved guard    {perf:P:lane:L}:guard
-- KEYS[8]:  permit bindings     {perf:P:lane:L}:permits
-- KEYS[9]:  idempotency store   {perf:P:lane:L}:idem
-- KEYS[10]: reservations hash   {perf:P:lane:L}:reservations
-- KEYS[11]: res_detail hash     {perf:P:lane:L}:res_detail
-- KEYS[12]: outbox hash         {perf:P:lane:L}:outbox
-- KEYS[13]: seq_res hash        {perf:P:lane:L}:seq_res
-- KEYS[14]: policies hash       {perf:P:lane:L}:policies
-- ARGV[1]:  expectedEpoch
-- ARGV[2]:  expectedOwner
-- ARGV[3]:  nowMs (t)
-- ARGV[4]:  leaseNotAfterMs
-- ARGV[5]:  salesStartsAtMs
-- ARGV[6]:  salesEndsAtMs
-- ARGV[7]:  lastSellableAtMs
-- ARGV[8]:  checkInClosesAtMs (K)
-- ARGV[9]:  checkoutDurationMs (D)
-- ARGV[10]: authLeaseExpMs
-- ARGV[11]: requiresPermit ("1"/"0")
-- ARGV[12]: permitBindingKey
-- ARGV[13]: permitExpMs
-- ARGV[14]: customerId
-- ARGV[15]: campaignId
-- ARGV[16]: campaignCustomerLimit
-- ARGV[17]: performanceCustomerLimit
-- ARGV[18]: idemKey
-- ARGV[19]: fingerprint
-- ARGV[20]: reservationId
-- ARGV[21]: operationId
-- ARGV[22]: payloadHash
-- ARGV[23]: resDetailTemplateJson
-- ARGV[24..N]: quintuples of (offerId, categoryId, sourceType[GENERAL|DEDICATED], quantity, offerVersion)

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local nowMs = tonumber(ARGV[3])
local leaseNotAfterMs = tonumber(ARGV[4])
local salesStartMs = tonumber(ARGV[5])
local salesEndMs = tonumber(ARGV[6])
local lastSellableMs = tonumber(ARGV[7])
local checkInClosesMs = tonumber(ARGV[8])
local checkoutDurMs = tonumber(ARGV[9])
local authLeaseExpMs = tonumber(ARGV[10])
local requiresPermit = ARGV[11] == "1"
local permitKey = ARGV[12]
local permitExpMs = tonumber(ARGV[13])
local customerId = ARGV[14]
local campaignId = ARGV[15]
local campaignLimit = tonumber(ARGV[16])
local perfLimit = tonumber(ARGV[17])
local idemKey = ARGV[18]
local fingerprint = ARGV[19]
local reservationId = ARGV[20]
local opId = ARGV[21]
local payloadHash = ARGV[22]
local resDetailTemplateJson = ARGV[23]

-- 1. Pre-validate all scalar and item arguments before any state read/write
if not expectedEpoch or expectedEpoch < 1 or not expectedOwner or expectedOwner == ""
   or not nowMs or not leaseNotAfterMs or not salesStartMs or not salesEndMs
   or not lastSellableMs or not checkInClosesMs or not checkoutDurMs or checkoutDurMs <= 0
   or not authLeaseExpMs or not campaignLimit or campaignLimit <= 0
   or not perfLimit or perfLimit <= 0
   or not customerId or customerId == "" or not campaignId or campaignId == ""
   or not idemKey or idemKey == "" or not fingerprint or fingerprint == ""
   or not reservationId or reservationId == "" or not opId or opId == ""
   or not resDetailTemplateJson or resDetailTemplateJson == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if (#ARGV - 23) < 5 or ((#ARGV - 23) % 5) ~= 0 then
  return {"ERR", "INVALID_ITEMS"}
end

-- 2. Check lane ACTIVE, exact epoch, and exact owner incarnation
local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

-- 3. Idempotent replay / incompatible fingerprint conflict (preserves original frozen deadline!)
local existingIdem = redis.call("HGET", KEYS[9], idemKey)
if existingIdem then
  local sep1 = string.find(existingIdem, "|", 1, true)
  local storedFp = string.sub(existingIdem, 1, sep1 - 1)
  local storedPayload = string.sub(existingIdem, sep1 + 1)
  if storedFp ~= fingerprint then
    return {"ERR", "IDEMPOTENCY_CONFLICT"}
  end
  local sep2 = string.find(storedPayload, "|", 1, true)
  local existingResId = string.sub(storedPayload, 1, sep2 - 1)
  local existingDetail = redis.call("HGET", KEYS[11], existingResId) or ""
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", storedPayload, existingDetail, curAcked}
end

-- 4. Cutoff & server-authoritative permit binding validation at logical acceptance time t (ADR-01 + COR-004 + AUD-11)
if nowMs < salesStartMs then
  return {"ERR", "SALES_WINDOW_CLOSED"}
end
local effectiveCutoffMs = math.min(salesEndMs, lastSellableMs, authLeaseExpMs, leaseNotAfterMs)
if requiresPermit then
  if not permitKey or permitKey == "" then
    return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
  end
  local bindingState = redis.call("HGET", KEYS[8], permitKey)
  if not bindingState then
    return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
  end
  if string.sub(bindingState, 1, 7) == "ACTIVE|" then
    local p1 = string.find(bindingState, "|", 8, true)
    local p2 = p1 and string.find(bindingState, "|", p1 + 1, true)
    if not p1 or not p2 then
      return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
    end
    local boundCust = string.sub(bindingState, 8, p1 - 1)
    local boundCamp = string.sub(bindingState, p1 + 1, p2 - 1)
    local boundExpMs = tonumber(string.sub(bindingState, p2 + 1))
    if boundCust ~= customerId or boundCamp ~= campaignId or not boundExpMs or nowMs >= boundExpMs then
      return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
    end
    effectiveCutoffMs = math.min(effectiveCutoffMs, boundExpMs)
  elseif bindingState == "ACTIVE" then
    if not permitExpMs then
      return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
    end
    effectiveCutoffMs = math.min(effectiveCutoffMs, permitExpMs)
  else
    return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
  end
end
if nowMs >= effectiveCutoffMs then
  return {"ERR", "SALES_WINDOW_CLOSED"}
end
local checkoutDeadlineMs = nowMs + checkoutDurMs
if checkoutDeadlineMs > checkInClosesMs then
  return {"ERR", "CHECKOUT_EXCEEDS_CHECKIN_CLOSE"}
end

-- 5. One unresolved reservation guard per (customer, performance) in lane
local activeGuard = redis.call("HGET", KEYS[7], customerId)
if activeGuard and activeGuard ~= "" then
  return {"ERR", "UNRESOLVED_RESERVATION_EXISTS"}
end

-- 7. Aggregate basket demand across repeated offers and shared sources BEFORE any validation/mutation!
local totalQty = 0
local generalDemand = {}
local dedicatedDemand = {}
local quotaDemand = {}
local heldDemand = {}
local offerVersionReq = {}
local offerOrder = {}
local catOrder = {}

for i = 24, #ARGV, 5 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local srcType = ARGV[i + 2]
  local qty = tonumber(ARGV[i + 3])
  local reqOfferVer = tonumber(ARGV[i + 4])
  if not offerId or offerId == "" or not catId or catId == ""
     or not qty or qty <= 0 or math.floor(qty) ~= qty
     or not reqOfferVer or reqOfferVer < 1 then
    return {"ERR", "INVALID_QUANTITY"}
  end
  totalQty = totalQty + qty
  if heldDemand[catId] == nil then
    heldDemand[catId] = 0
    table.insert(catOrder, catId)
  end
  heldDemand[catId] = heldDemand[catId] + qty

  if srcType == "GENERAL" then
    generalDemand[catId] = (generalDemand[catId] or 0) + qty
  elseif srcType == "DEDICATED" then
    dedicatedDemand[offerId] = (dedicatedDemand[offerId] or 0) + qty
  else
    return {"ERR", "INVALID_SOURCE_TYPE"}
  end

  if quotaDemand[offerId] == nil then
    quotaDemand[offerId] = 0
    offerVersionReq[offerId] = reqOfferVer
    table.insert(offerOrder, offerId)
  elseif offerVersionReq[offerId] ~= reqOfferVer then
    return {"ERR", "STALE_OFFER_VERSION"}
  end
  quotaDemand[offerId] = quotaDemand[offerId] + qty
end

-- 8. Validate authoritative Redis policy state + ALL aggregated stock, quota, and customer ceilings (ZERO writes have occurred!)
for _, offerId in ipairs(offerOrder) do
  local rawPolicy = redis.call("HGET", KEYS[14], offerId)
  if not rawPolicy or rawPolicy == "" then
    return {"ERR", "STALE_OFFER_VERSION"}
  end
  local pol = cjson.decode(rawPolicy)
  if not pol or pol["active"] ~= true or tonumber(pol["offerVersion"]) ~= offerVersionReq[offerId]
     or pol["campaignId"] ~= campaignId then
    return {"ERR", "STALE_OFFER_VERSION"}
  end
end
for _, catId in ipairs(catOrder) do
  local needGen = generalDemand[catId]
  if needGen and needGen > 0 then
    local availGen = tonumber(redis.call("HGET", KEYS[2], catId) or "0")
    if availGen < needGen then
      return {"ERR", "INSUFFICIENT_STOCK"}
    end
  end
end

for _, offerId in ipairs(offerOrder) do
  local needDed = dedicatedDemand[offerId]
  if needDed and needDed > 0 then
    local availDed = tonumber(redis.call("HGET", KEYS[3], offerId) or "0")
    if availDed < needDed then
      return {"ERR", "INSUFFICIENT_STOCK"}
    end
  end
  local remQuotaRaw = redis.call("HGET", KEYS[5], offerId)
  if remQuotaRaw and remQuotaRaw ~= "UNBOUNDED" then
    local remQuota = tonumber(remQuotaRaw)
    if not remQuota or remQuota < quotaDemand[offerId] then
      return {"ERR", "OFFER_CAP_EXCEEDED"}
    end
  end
end

local campAllowanceKey = campaignId .. ":" .. customerId
local perfAllowanceKey = "PERF:" .. customerId
local usedCamp = tonumber(redis.call("HGET", KEYS[6], campAllowanceKey) or "0")
local usedPerf = tonumber(redis.call("HGET", KEYS[6], perfAllowanceKey) or "0")
if (usedCamp + totalQty) > campaignLimit or (usedPerf + totalQty) > perfLimit then
  return {"ERR", "CUSTOMER_LIMIT_EXCEEDED"}
end

-- 9. All checks passed -> apply atomic conserved mutations + full transactional outbox record!
for _, catId in ipairs(catOrder) do
  local needGen = generalDemand[catId]
  if needGen and needGen > 0 then
    redis.call("HINCRBY", KEYS[2], catId, -needGen)
  end
  redis.call("HINCRBY", KEYS[4], catId, heldDemand[catId])
end

for _, offerId in ipairs(offerOrder) do
  local needDed = dedicatedDemand[offerId]
  if needDed and needDed > 0 then
    redis.call("HINCRBY", KEYS[3], offerId, -needDed)
  end
  local remQuotaRaw = redis.call("HGET", KEYS[5], offerId)
  if remQuotaRaw and remQuotaRaw ~= "UNBOUNDED" then
    redis.call("HINCRBY", KEYS[5], offerId, -quotaDemand[offerId])
  end
end

redis.call("HINCRBY", KEYS[6], campAllowanceKey, totalQty)
redis.call("HINCRBY", KEYS[6], perfAllowanceKey, totalQty)
redis.call("HSET", KEYS[7], customerId, reservationId)
if requiresPermit then
  redis.call("HSET", KEYS[8], permitKey, "CONSUMED:" .. reservationId)
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(currentEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local snap = cjson.decode(resDetailTemplateJson)
snap["epoch"] = currentEpoch
snap["sequence"] = seq
snap["status"] = "PROVISIONAL"
local detailJson = cjson.encode(snap)

local resPayload = reservationId .. "|" .. tostring(currentEpoch) .. "|" .. tostring(seq) .. "|" .. tostring(nowMs) .. "|" .. tostring(checkoutDeadlineMs) .. "|PROVISIONAL"
redis.call("HSET", KEYS[10], reservationId, resPayload)
redis.call("HSET", KEYS[11], reservationId, detailJson)
redis.call("HSET", KEYS[9], idemKey, fingerprint .. "|" .. resPayload)
redis.call("HSET", KEYS[13], tostring(seq), reservationId)

local outboxJson = cjson.encode({
  epoch = currentEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = "RESERVE",
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  reservationId = reservationId,
  detailJson = detailJson
})
redis.call("HSET", KEYS[12], tostring(seq), outboxJson)

return {"OK", "RESERVED", reservationId, tostring(currentEpoch), tostring(seq), tostring(nowMs), tostring(checkoutDeadlineMs), priorHash, endHash, detailJson}
