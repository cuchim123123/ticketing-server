-- Fence lane (ADR-01) or manage grant binding install/revoke (ADR-03) atomically in co-located slot.
-- KEYS[1]: meta, KEYS[2]: permits, KEYS[3]: ops, KEYS[4]: pending
-- ARGV[1]: action (FENCE_LANE | INSTALL_BINDING | REVOKE_BINDING | FINALIZE_GUARD)
-- ARGV[2]: expectedEpoch, ARGV[3]: nowEpochSec, ARGV[4]: operationId, ARGV[5]: targetKey, ARGV[6]: expectedValue, ARGV[7]: payloadHash

local action = ARGV[1]
local expectedEpoch = tonumber(ARGV[2])
local nowSec = tonumber(ARGV[3])
local opId = ARGV[4]
local targetKey = ARGV[5]
local payloadHash = ARGV[7]

local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
if action == "FENCE_LANE" then
  if currentEpoch ~= expectedEpoch then
    return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
  end
  redis.call("HSET", KEYS[1], "status", "FENCING", "updatedAt", tostring(nowSec))
  return {"OK", "FENCED", tostring(currentEpoch)}
end

if redis.call("HGET", KEYS[1], "status") ~= "ACTIVE" or currentEpoch ~= expectedEpoch then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local existing = redis.call("HGET", KEYS[3], opId)
if existing then
  return {"OK", "REPLAY", existing}
end

local outcome = "APPLIED"
if action == "INSTALL_BINDING" then
  local cur = redis.call("HGET", KEYS[2], targetKey)
  if not cur then
    redis.call("HSET", KEYS[2], targetKey, "ACTIVE")
    outcome = "INSTALLED"
  else
    outcome = cur
  end
elseif action == "REVOKE_BINDING" then
  local cur = redis.call("HGET", KEYS[2], targetKey)
  if cur and string.sub(cur, 1, 9) == "CONSUMED:" then
    outcome = "ALREADY_CONSUMED"
  else
    redis.call("HSET", KEYS[2], targetKey, "REVOKED")
    outcome = "UNUSED_REVOKED"
  end
else
  return {"ERR", "UNKNOWN_ACTION"}
end

local seq = tonumber(redis.call("HGET", KEYS[1], "seq") or "0") + 1
local priorHash = redis.call("HGET", KEYS[1], "endHash") or "GENESIS"
local endHash = redis.sha1hex(priorHash .. "|" .. tostring(currentEpoch) .. "|" .. tostring(seq) .. "|" .. payloadHash)
redis.call("HSET", KEYS[1], "seq", tostring(seq), "priorHash", priorHash, "endHash", endHash, "updatedAt", tostring(nowSec))
redis.call("HSET", KEYS[3], opId, outcome)
redis.call("RPUSH", KEYS[4], tostring(currentEpoch) .. "|" .. tostring(seq) .. "|" .. action .. "|" .. opId .. "|" .. payloadHash .. "|" .. priorHash .. "|" .. endHash .. "|" .. tostring(nowSec))
return {"OK", outcome, tostring(seq), priorHash, endHash}
