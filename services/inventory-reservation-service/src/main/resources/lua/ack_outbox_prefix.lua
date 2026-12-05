-- Atomic contiguous-prefix outbox acknowledgement (ADR-01):
-- Verifies exact epoch, owner, and contiguous ackedSeq == fromSeq - 1 before advancing ackedSeq = toSeq.
-- Deletes ONLY [fromSeq..toSeq] from :outbox and promotes ONLY PROVISIONAL reservations in [fromSeq..toSeq] to HELD.
-- Mathematically impossible for a later ACK to promote an earlier unacknowledged reservation!
-- KEYS[1]: meta, KEYS[2]: outbox, KEYS[3]: reservations, KEYS[4]: res_detail, KEYS[5]: seq_res
-- ARGV[1]: expectedEpoch, ARGV[2]: expectedOwner, ARGV[3]: fromSeq, ARGV[4]: toSeq, ARGV[5]: nowMs

local expectedEpoch = tonumber(ARGV[1])
local expectedOwner = ARGV[2]
local fromSeq = tonumber(ARGV[3])
local toSeq = tonumber(ARGV[4])
local nowMs = tonumber(ARGV[5])

if not expectedEpoch or expectedEpoch < 1 or not expectedOwner or expectedOwner == ""
   or not fromSeq or fromSeq < 1 or not toSeq or toSeq < fromSeq or not nowMs then
  return {"ERR", "INVALID_ARGUMENTS"}
end

local status = redis.call("HGET", KEYS[1], "status")
local currentEpoch = tonumber(redis.call("HGET", KEYS[1], "epoch") or "0")
local currentOwner = redis.call("HGET", KEYS[1], "owner") or ""
if status ~= "ACTIVE" or currentEpoch ~= expectedEpoch or currentOwner ~= expectedOwner then
  return {"ERR", "LANE_FENCED_OR_STALE_EPOCH"}
end

local curAcked = tonumber(redis.call("HGET", KEYS[1], "ackedSeq") or "0")
if curAcked >= toSeq then
  return {"OK", "ALREADY_ACKED", tostring(curAcked)}
end
if curAcked ~= (fromSeq - 1) then
  return {"ERR", "NON_CONTIGUOUS_ACK_PREFIX"}
end

for s = fromSeq, toSeq do
  local seqStr = tostring(s)
  redis.call("HDEL", KEYS[2], seqStr)
  local resId = redis.call("HGET", KEYS[5], seqStr)
  if resId then
    local summary = redis.call("HGET", KEYS[3], resId)
    if summary and string.find(summary, "|PROVISIONAL", 1, true) then
      local updatedSummary = string.gsub(summary, "|PROVISIONAL$", "|HELD")
      redis.call("HSET", KEYS[3], resId, updatedSummary)
    end
    local detail = redis.call("HGET", KEYS[4], resId)
    if detail then
      local snap = cjson.decode(detail)
      if snap["status"] == "PROVISIONAL" then
        snap["status"] = "HELD"
        redis.call("HSET", KEYS[4], resId, cjson.encode(snap))
      end
    end
    redis.call("HDEL", KEYS[5], seqStr)
  end
end

redis.call("HSET", KEYS[1], "ackedSeq", tostring(toSeq), "updatedAt", tostring(nowMs))
return {"OK", "ACKED", tostring(toSeq)}
