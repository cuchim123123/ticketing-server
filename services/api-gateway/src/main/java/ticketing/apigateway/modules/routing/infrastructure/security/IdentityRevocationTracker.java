package ticketing.apigateway.modules.routing.infrastructure.security;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import ticketing.apigateway.modules.routing.application.ports.outbound.IdentityRevocationPort;

/**
 * Bounded TTL in-memory tracker populated from {@code ticketing.identity.events.v1} enforcing
 * immediate user suspension and eligibility-version revocation at the gateway edge (AUD-23).
 */
public final class IdentityRevocationTracker implements IdentityRevocationPort {
  private static final int MAX_ENTRIES = 65_536;
  private static final long DEFAULT_TTL_MS = Duration.ofHours(1).toMillis();

  private final ObjectMapper objectMapper;
  private final long ttlMs;
  private final ConcurrentHashMap<UUID, Long> suspendedUntilMs = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<UUID, VersionWatermark> minEligibilityVersions =
      new ConcurrentHashMap<>();

  public IdentityRevocationTracker(ObjectMapper objectMapper) {
    this(objectMapper, DEFAULT_TTL_MS);
  }

  public IdentityRevocationTracker(ObjectMapper objectMapper, long ttlMs) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.ttlMs = Math.max(1_000L, ttlMs);
  }

  public void markUserSuspended(UUID userId, long eligibilityVersion, Instant now) {
    Objects.requireNonNull(userId, "userId required");
    long expiresAt = now.toEpochMilli() + ttlMs;
    evictExpiredIfOversized(suspendedUntilMs, now.toEpochMilli());
    suspendedUntilMs.merge(userId, expiresAt, Math::max);
    if (eligibilityVersion > 0L) {
      recordMinEligibilityVersion(userId, eligibilityVersion, now);
    }
  }

  public void recordMinEligibilityVersion(UUID userId, long eligibilityVersion, Instant now) {
    Objects.requireNonNull(userId, "userId required");
    if (eligibilityVersion <= 0L) {
      return;
    }
    long expiresAt = now.toEpochMilli() + ttlMs;
    evictExpiredVersionIfOversized(now.toEpochMilli());
    minEligibilityVersions.compute(
        userId,
        (k, existing) ->
            existing == null || eligibilityVersion > existing.minVersion()
                ? new VersionWatermark(eligibilityVersion, expiresAt)
                : new VersionWatermark(
                    existing.minVersion(), Math.max(existing.expiresAtMs(), expiresAt)));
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
        case "CustomerGroupMembershipChanged" -> {
          UUID customerId = parseUuid(payload, "customerId");
          if (customerId != null) {
            recordMinEligibilityVersion(customerId, eligibilityVersion, now);
          }
        }
        default -> {
          // UserRegistered / CustomerGroupArchived handled by downstream group verifiers.
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      return;
    }
  }

  @Override
  public boolean isRevoked(UUID userId, long eligibilityVersion, Instant now) {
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
    if (raw.isBlank()) {
      return null;
    }
    return UUID.fromString(raw);
  }

  private static void evictExpiredIfOversized(ConcurrentHashMap<UUID, Long> map, long nowMs) {
    if (map.size() < MAX_ENTRIES) {
      return;
    }
    for (Map.Entry<UUID, Long> e : map.entrySet()) {
      if (nowMs >= e.getValue()) {
        map.remove(e.getKey(), e.getValue());
      }
    }
  }

  private void evictExpiredVersionIfOversized(long nowMs) {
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
