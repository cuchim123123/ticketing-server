-- Lane control (FENCE_LANE) and atomic permit binding management (INSTALL_BINDING / REVOKE_BINDING)
-- with full transactional outbox recording so bindings advance the journal cleanly without creating gaps.
-- KEYS[1]: meta, KEYS[2]: permits, KEYS[3]: ops, KEYS[4]: outbox
-- ARGV[1]: action (FENCE_LANE|INSTALL_BINDING|REVOKE_BINDING), ARGV[2]: expectedEpoch, ARGV[3]: expectedOwner,
-- ARGV[4]: nowMs, ARGV[5]: opId, ARGV[6]: bindingKey, ARGV[7]: payloadHash, ARGV[8]: detailJson, ARGV[9]: bindingValue (optional)

local action = ARGV[1]
local expectedEpoch = tonumber(ARGV[2])
local expectedOwner = ARGV[3]
local nowMs = tonumber(ARGV[4])
local opId = ARGV[5]
local bindingKey = ARGV[6]
local payloadHash = ARGV[7]
local detailJson = ARGV[8]
local bindingValue = ARGV[9]
if not bindingValue or bindingValue == "" then
  bindingValue = "ACTIVE"
end

if not action or not expectedEpoch or expectedEpoch < 1 or not nowMs then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")

if action == "FENCE_LANE" then
  if not status then
    return {"OK", "ALREADY_ABSENT"}
  end
  if currentEpoch > expectedEpoch then
    return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
  end
  if status == "CANCELLED" then
    return {"OK", "CANCELLED"}
  end
  redis.call("HSET", KEYS[1], "status", "FENCED", "updatedAt", tostring(nowMs))
  return {"OK", "FENCED"}
end

if action == "CANCEL_PERFORMANCE" then
  if not status then
    return {"OK", "ALREADY_ABSENT"}
  end
  if currentEpoch > expectedEpoch then
    return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
  end
  redis.call("HSET", KEYS[1], "status", "CANCELLED", "updatedAt", tostring(nowMs))
  return {"OK", "CANCELLED"}
end

if not expectedOwner or expectedOwner == "" or not opId or opId == "" or not bindingKey or bindingKey == "" then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existingOp = redis.call("HGET", KEYS[3], opId)
if existingOp then
  local curAcked = redis.call("HGET", KEYS[1], "ackedSeq") or "0"
  return {"OK", "REPLAY", existingOp, curAcked}
end

local cur = redis.call("HGET", KEYS[2], bindingKey)
local curIsActive = cur == "ACTIVE" or (cur and string.sub(cur, 1, 7) == "ACTIVE|")
local outcome = nil
local mutType = nil

if action == "INSTALL_BINDING" then
  mutType = "INSTALL_BINDING"
  if not cur or curIsActive then
    redis.call("HSET", KEYS[2], bindingKey, bindingValue)
    outcome = "INSTALLED"
  else
    outcome = cur
  end
elseif action == "REVOKE_BINDING" then
  mutType = "REVOKE_BINDING"
  if not cur or curIsActive or cur == "REVOKED" then
    redis.call("HSET", KEYS[2], bindingKey, "REVOKED")
    outcome = "UNUSED_REVOKED"
  else
    outcome = "ALREADY_CONSUMED"
  end
else
  return {"ERR", "UNKNOWN_ACTION"}
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)

redis.call("HSET", KEYS[1],
  "seq", tostring(seq),
  "priorHash", priorHash,
  "endHash", endHash,
  "updatedAt", tostring(nowMs))

local opValue = tostring(expectedEpoch) .. "|" .. tostring(seq) .. "|" .. outcome
redis.call("HSET", KEYS[3], opId, opValue)

local outboxJson = cjson.encode({
  epoch = expectedEpoch,
  sequence = seq,
  ownerInstanceId = expectedOwner,
  operationId = opId,
  mutationType = mutType,
  payloadHash = payloadHash,
  priorHash = priorHash,
  endHash = endHash,
  logicalTimeMillis = nowMs,
  detailJson = detailJson
})
redis.call("HSET", KEYS[4], tostring(seq), outboxJson)

return {"OK", outcome, tostring(expectedEpoch), tostring(seq), priorHash, endHash}
