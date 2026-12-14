package ticketing.admission.configuration;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Bounded TTL tracker populated from {@code ticketing.identity.events.v1} enforcing immediate user
 * suspension, eligibility-version revocation, and customer-group archival/removal (AUD-23).
 */
public final class IdentityRevocationTracker implements IdentityRevocationChecker {
  private static final int MAX_ENTRIES = 65_536;
  private static final long DEFAULT_TTL_MS = Duration.ofHours(1).toMillis();

  private final ObjectMapper objectMapper;
  private final long ttlMs;
  private final ConcurrentHashMap<UUID, Long> suspendedUntilMs = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<UUID, VersionWatermark> minEligibilityVersions =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Long> archivedGroupsUntilMs = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, Long> removedMembershipUntilMs =
      new ConcurrentHashMap<>();

  public IdentityRevocationTracker(ObjectMapper objectMapper) {
    this(objectMapper, DEFAULT_TTL_MS);
  }

  public IdentityRevocationTracker(ObjectMapper objectMapper, long ttlMs) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.ttlMs = Math.max(1_000L, ttlMs);
  }

  public void markUserSuspended(UUID userId, long eligibilityVersion, Instant now) {
    long exp = now.toEpochMilli() + ttlMs;
    evictExpired(suspendedUntilMs, now.toEpochMilli());
    suspendedUntilMs.merge(userId, exp, Math::max);
    if (eligibilityVersion > 0L) {
      recordMinEligibilityVersion(userId, eligibilityVersion, now);
    }
  }

  public void recordMinEligibilityVersion(UUID userId, long eligibilityVersion, Instant now) {
    if (eligibilityVersion <= 0L) {
      return;
    }
    long exp = now.toEpochMilli() + ttlMs;
    evictExpiredVersions(now.toEpochMilli());
    minEligibilityVersions.compute(
        userId,
        (k, existing) ->
            existing == null || eligibilityVersion > existing.minVersion()
                ? new VersionWatermark(eligibilityVersion, exp)
                : new VersionWatermark(
                    existing.minVersion(), Math.max(existing.expiresAtMs(), exp)));
  }

  public void markGroupArchived(UUID groupId, Instant now) {
    evictExpired(archivedGroupsUntilMs, now.toEpochMilli());
    archivedGroupsUntilMs.merge(groupId.toString(), now.toEpochMilli() + ttlMs, Math::max);
  }

  public void markGroupMembershipRemoved(UUID userId, UUID groupId, Instant now) {
    evictExpired(removedMembershipUntilMs, now.toEpochMilli());
    removedMembershipUntilMs.merge(
        membershipKey(userId, groupId.toString()), now.toEpochMilli() + ttlMs, Math::max);
  }

  public void clearGroupMembershipRemoved(UUID userId, UUID groupId) {
    removedMembershipUntilMs.remove(membershipKey(userId, groupId.toString()));
  }

  public boolean isUserRevoked(UUID userId, long eligibilityVersion, Instant now) {
    if (userId == null) {
      return false;
    }
    long nowMs = now.toEpochMilli();
    Long suspExp = suspendedUntilMs.get(userId);
    if (suspExp != null) {
      if (nowMs < suspExp) {
        return true;
      }
      suspendedUntilMs.remove(userId, suspExp);
    }
    if (eligibilityVersion > 0L) {
      VersionWatermark wm = minEligibilityVersions.get(userId);
      if (wm != null) {
        if (nowMs >= wm.expiresAtMs()) {
          minEligibilityVersions.remove(userId, wm);
        } else if (eligibilityVersion < wm.minVersion()) {
          return true;
        }
      }
    }
    return false;
  }

  public Set<String> filterActiveGroups(UUID userId, Set<String> groups, Instant now) {
    if (groups == null || groups.isEmpty()) {
      return Set.of();
    }
    long nowMs = now.toEpochMilli();
    return groups.stream()
        .filter(g -> !isGroupArchived(g, nowMs))
        .filter(g -> userId == null || !isMembershipRemoved(userId, g, nowMs))
        .collect(Collectors.toUnmodifiableSet());
  }

  public void applyEventJson(String rawJson, Instant now) {
    if (rawJson == null || rawJson.isBlank()) {
      return;
    }
    try {
      JsonNode root = objectMapper.readTree(rawJson);
      JsonNode payload = unwrapPayload(root);
      String eventType = textField(root, payload, "eventType");
      long eligibilityVersion = payload.path("eligibilityVersion").asLong(0L);
      switch (eventType) {
        case "UserSuspended" -> {
          UUID userId = parseUuid(payload, "userId");
          if (userId != null) {
            markUserSuspended(userId, eligibilityVersion, now);
          }
        }
        case "UserAccessChanged" -> {
          UUID userId = parseUuid(payload, "userId");
          if (userId != null) {
            if ("SUSPENDED".equalsIgnoreCase(payload.path("status").asText(""))) {
              markUserSuspended(userId, eligibilityVersion, now);
            } else {
              recordMinEligibilityVersion(userId, eligibilityVersion, now);
            }
          }
        }
        case "CustomerGroupArchived" -> {
          UUID groupId = parseUuid(payload, "groupId");
          if (groupId != null) {
            markGroupArchived(groupId, now);
          }
        }
        case "CustomerGroupMembershipChanged" -> {
          UUID customerId = parseUuid(payload, "customerId");
          UUID groupId = parseUuid(payload, "groupId");
          String action = payload.path("action").asText("");
          if (customerId != null && groupId != null) {
            if ("REMOVED".equalsIgnoreCase(action) || "GROUP_ARCHIVED".equalsIgnoreCase(action)) {
              markGroupMembershipRemoved(customerId, groupId, now);
            } else if ("ADDED".equalsIgnoreCase(action)) {
              clearGroupMembershipRemoved(customerId, groupId);
            }
          }
          if (customerId != null) {
            recordMinEligibilityVersion(customerId, eligibilityVersion, now);
          }
        }
        default -> {
          // Other identity events do not revoke eligibility.
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      return;
    }
  }

  private boolean isGroupArchived(String groupId, long nowMs) {
    Long exp = archivedGroupsUntilMs.get(groupId);
    if (exp == null) {
      return false;
    }
    if (nowMs >= exp) {
      archivedGroupsUntilMs.remove(groupId, exp);
      return false;
    }
    return true;
  }

  private boolean isMembershipRemoved(UUID userId, String groupId, long nowMs) {
    String key = membershipKey(userId, groupId);
    Long exp = removedMembershipUntilMs.get(key);
    if (exp == null) {
      return false;
    }
    if (nowMs >= exp) {
      removedMembershipUntilMs.remove(key, exp);
      return false;
    }
    return true;
  }

  private static String membershipKey(UUID userId, String groupId) {
    return userId + ":" + groupId;
  }

  private JsonNode unwrapPayload(JsonNode root) throws JsonProcessingException {
    JsonNode current = root;
    for (int depth = 0; depth < 3; depth++) {
      if (current == null || current.isNull()) {
        return objectMapper.createObjectNode();
      }
      if (current.isTextual()) {
        current = objectMapper.readTree(current.asText());
        continue;
      }
      if (current.has("payloadJson") && current.get("payloadJson").isTextual()) {
        current = objectMapper.readTree(current.get("payloadJson").asText());
        continue;
      }
      if (current.has("payload")) {
        JsonNode inner = current.get("payload");
        if (inner.isObject()) {
          current = inner;
          continue;
        }
        if (inner.isTextual()) {
          current = objectMapper.readTree(inner.asText());
          continue;
        }
      }
      break;
    }
    return current;
  }

  private static String textField(JsonNode primary, JsonNode secondary, String field) {
    if (primary != null && primary.hasNonNull(field) && !primary.get(field).asText().isBlank()) {
      return primary.get(field).asText();
    }
    if (secondary != null
        && secondary.hasNonNull(field)
        && !secondary.get(field).asText().isBlank()) {
      return secondary.get(field).asText();
    }
    return "";
  }

  private static UUID parseUuid(JsonNode node, String field) {
    if (node == null || !node.hasNonNull(field)) {
      return null;
    }
    String raw = node.get(field).asText("");
    return raw.isBlank() ? null : UUID.fromString(raw);
  }

  private static <K> void evictExpired(ConcurrentHashMap<K, Long> map, long nowMs) {
    if (map.size() < MAX_ENTRIES) {
      return;
    }
    for (Map.Entry<K, Long> e : map.entrySet()) {
      if (nowMs >= e.getValue()) {
        map.remove(e.getKey(), e.getValue());
      }
    }
  }

  private void evictExpiredVersions(long nowMs) {
    if (minEligibilityVersions.size() < MAX_ENTRIES) {
      return;
    }
    for (Map.Entry<UUID, VersionWatermark> e : minEligibilityVersions.entrySet()) {
      if (nowMs >= e.getValue().expiresAtMs()) {
        minEligibilityVersions.remove(e.getKey(), e.getValue());
      }
    }
  }

  private record VersionWatermark(long minVersion, long expiresAtMs) {}
}
