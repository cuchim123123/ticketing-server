-- Atomic multi-category all-or-none reservation within co-located lane {perf:P:lane:L}.
-- Enforces ADR-01 (logical decision time t, fixed checkoutDeadline = t + D <= K, leaseNotAfter, epoch, chained hash, pending append)
-- and ADR-02 (escrow stock conservation C = G + sum(D) + H + S + X + T, caps, per-customer limit, one unresolved guard, permit consumption).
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
-- KEYS[11]: pending handoff     {perf:P:lane:L}:pending
-- ARGV[1]: expectedEpoch, ARGV[2]: nowEpochSec (t), ARGV[3]: leaseNotAfterSec,
-- ARGV[4]: salesStartsAtSec, ARGV[5]: salesEndsAtSec, ARGV[6]: lastSellableAtSec,
-- ARGV[7]: checkInClosesAtSec (K), ARGV[8]: checkoutDurationSec (D),
-- ARGV[9]: authLeaseExpSec, ARGV[10]: requiresPermit ("1"/"0"), ARGV[11]: permitBindingKey, ARGV[12]: permitExpSec,
-- ARGV[13]: customerId, ARGV[14]: campaignId, ARGV[15]: customerLimit,
-- ARGV[16]: idemKey, ARGV[17]: fingerprint, ARGV[18]: reservationId, ARGV[19]: operationId, ARGV[20]: payloadHash,
-- ARGV[21..N]: quads of (offerId, categoryId, sourceType[GENERAL|DEDICATED], quantity)

local expectedEpoch = tonumber(ARGV[1])
local nowSec = tonumber(ARGV[2])
local leaseNotAfter = tonumber(ARGV[3])
local salesStart = tonumber(ARGV[4])
local salesEnd = tonumber(ARGV[5])
local lastSellable = tonumber(ARGV[6])
local checkInCloses = tonumber(ARGV[7])
local checkoutDur = tonumber(ARGV[8])
local authLeaseExp = tonumber(ARGV[9])
local requiresPermit = ARGV[10] == "1"
local permitKey = ARGV[11]
local permitExp = tonumber(ARGV[12])
local customerId = ARGV[13]
local campaignId = ARGV[14]
local customerLimit = tonumber(ARGV[15])
local idemKey = ARGV[16]
local fingerprint = ARGV[17]
local reservationId = ARGV[18]
local opId = ARGV[19]
local payloadHash = ARGV[20]

-- 1. Pre-validate all arguments before any state access/mutation
if not expectedEpoch or not nowSec or not leaseNotAfter or not salesStart or not salesEnd
   or not lastSellable or not checkInCloses or not checkoutDur or not authLeaseExp or not customerLimit then
  return {"ERR", "INVALID_ARGUMENTS"}
end
if (#ARGV - 20) < 4 or ((#ARGV - 20) % 4) ~= 0 then
  return {"ERR", "INVALID_ITEMS"}
end

-- 2. Check lane active & epoch fencing
local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch then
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
  return {"OK", "REPLAY", storedPayload}
end

-- 4. Cutoff validation at logical acceptance time t (ADR-01 + COR-004)
if nowSec < salesStart then
  return {"ERR", "SALES_WINDOW_CLOSED"}
end
local effectiveCutoff = math.min(salesEnd, lastSellable, authLeaseExp, leaseNotAfter)
if requiresPermit then
  if not permitExp then
    return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
  end
  effectiveCutoff = math.min(effectiveCutoff, permitExp)
end
if nowSec >= effectiveCutoff then
  return {"ERR", "SALES_WINDOW_CLOSED"}
end
local checkoutDeadline = nowSec + checkoutDur
if checkoutDeadline > checkInCloses then
  return {"ERR", "CHECKOUT_EXCEEDS_CHECKIN_CLOSE"}
end

-- 5. One unresolved reservation guard per (customer, performance) in lane
local activeGuard = redis.call("HGET", KEYS[7], customerId)
if activeGuard and activeGuard ~= "" then
  return {"ERR", "UNRESOLVED_RESERVATION_EXISTS"}
end

-- 6. Permit binding verification if controlled admission
if requiresPermit then
  local bindingState = redis.call("HGET", KEYS[8], permitKey)
  if bindingState ~= "ACTIVE" then
    return {"ERR", "PERMIT_REQUIRED_OR_INVALID"}
  end
end

-- 7. Multi-category all-or-none validation (ZERO mutations yet!)
local totalQty = 0
local items = {}
for i = 21, #ARGV, 4 do
  local offerId = ARGV[i]
  local catId = ARGV[i + 1]
  local srcType = ARGV[i + 2]
  local qty = tonumber(ARGV[i + 3])
  if not qty or qty <= 0 then
    return {"ERR", "INVALID_QUANTITY"}
  end
  totalQty = totalQty + qty
  local available = 0
  if srcType == "GENERAL" then
    available = tonumber(redis.call("HGET", KEYS[2], catId) or "0")
  elseif srcType == "DEDICATED" then
    available = tonumber(redis.call("HGET", KEYS[3], offerId) or "0")
  else
    return {"ERR", "INVALID_SOURCE_TYPE"}
  end
  if available < qty then
    return {"ERR", "INSUFFICIENT_STOCK"}
  end
  local remQuotaRaw = redis.call("HGET", KEYS[5], offerId)
  if remQuotaRaw and remQuotaRaw ~= "UNBOUNDED" then
    local remQuota = tonumber(remQuotaRaw)
    if not remQuota or remQuota < qty then
      return {"ERR", "OFFER_CAP_EXCEEDED"}
    end
  end
  table.insert(items, {offerId, catId, srcType, qty})
end

local allowanceKey = campaignId .. ":" .. customerId
local usedAllowance = tonumber(redis.call("HGET", KEYS[6], allowanceKey) or "0")
if (usedAllowance + totalQty) > customerLimit then
  return {"ERR", "CUSTOMER_LIMIT_EXCEEDED"}
end

-- 8. All checks passed -> apply atomic conserved mutations
for _, it in ipairs(items) do
  local offerId, catId, srcType, qty = it[1], it[2], it[3], it[4]
  if srcType == "GENERAL" then
    redis.call("HINCRBY", KEYS[2], catId, -qty)
  else
    redis.call("HINCRBY", KEYS[3], offerId, -qty)
  end
  redis.call("HINCRBY", KEYS[4], catId, qty)
  local remQuotaRaw = redis.call("HGET", KEYS[5], offerId)
  if remQuotaRaw and remQuotaRaw ~= "UNBOUNDED" then
    redis.call("HINCRBY", KEYS[5], offerId, -qty)
  end
end

redis.call("HINCRBY", KEYS[6], allowanceKey, totalQty)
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
  "updatedAt", tostring(nowSec))

local resPayload = reservationId .. "|" .. tostring(currentEpoch) .. "|" .. tostring(seq) .. "|" .. tostring(nowSec) .. "|" .. tostring(checkoutDeadline) .. "|PROVISIONAL"
redis.call("HSET", KEYS[10], reservationId, resPayload)
redis.call("HSET", KEYS[9], idemKey, fingerprint .. "|" .. resPayload)

local pendingRec = tostring(currentEpoch) .. "|" .. tostring(seq) .. "|RESERVE|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec) .. "|" .. reservationId
redis.call("RPUSH", KEYS[11], pendingRec)

return {"OK", "RESERVED", reservationId, tostring(currentEpoch), tostring(seq), tostring(nowSec), tostring(checkoutDeadline), priorHash, endHash}
