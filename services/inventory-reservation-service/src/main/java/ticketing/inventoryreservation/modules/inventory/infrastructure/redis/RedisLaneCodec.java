package ticketing.inventoryreservation.modules.inventory.infrastructure.redis;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxPublishRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * Typed JSON serializer/deserializer for Redis lane policies, reservation snapshots, and atomic Lua
 * outbox records.
 */
public final class RedisLaneCodec {
  private final ObjectMapper objectMapper;

  public RedisLaneCodec(ObjectMapper objectMapper) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  public String toJson(Object value) {
    try {
      return objectMapper.writeValueAsString(value);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing Redis lane object", ex);
    }
  }

  public <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(
          "Failed deserializing Redis lane object as " + type.getSimpleName(), ex);
    }
  }

  public OutboxPublishRecord decodeOutboxRecord(LaneKey laneKey, String rawJson) {
    try {
      JsonNode node = objectMapper.readTree(rawJson);
      long epoch = node.get("epoch").asLong();
      long seq = node.get("sequence").asLong();
      String owner = node.get("ownerInstanceId").asText();
      String opId = node.get("operationId").asText();
      MutationType mutType = MutationType.valueOf(node.get("mutationType").asText());
      String payloadHash = node.get("payloadHash").asText();
      String priorHash = node.get("priorHash").asText();
      String endHash = node.get("endHash").asText();
      Instant logicalTime = Instant.ofEpochMilli(node.get("logicalTimeMillis").asLong());
      UUID reservationId =
          node.hasNonNull("reservationId") && !node.get("reservationId").asText().isBlank()
              ? UUID.fromString(node.get("reservationId").asText())
              : null;
      String detailJson = node.path("detailJson").asText("{}");
      MutationRecord record =
          new MutationRecord(
              epoch,
              seq,
              opId,
              mutType,
              payloadHash,
              priorHash,
              endHash,
              logicalTime,
              reservationId,
              detailJson);
      return new OutboxPublishRecord(laneKey, epoch, seq, owner, record);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed decoding Redis Lua outbox record", ex);
    }
  }

  public String encodeInitCapacityDetail(Map<UUID, Integer> initialGeneralByCategory) {
    Map<String, Object> detail = new LinkedHashMap<>();
    Map<String, Integer> caps = new LinkedHashMap<>();
    initialGeneralByCategory.forEach((k, v) -> caps.put(k.toString(), v));
    detail.put("capacities", caps);
    return toJson(detail);
  }

  public String encodePrepareAllocationDetail(
      UUID categoryId, UUID offerId, int dedicatedDelta, Integer quantityCap) {
    Map<String, Object> detail = new LinkedHashMap<>();
    detail.put("categoryId", categoryId.toString());
    detail.put("offerId", offerId.toString());
    detail.put("dedicatedDelta", dedicatedDelta);
    if (quantityCap != null) {
      detail.put("quantityCap", quantityCap);
    }
    return toJson(detail);
  }

  public String encodeActivatePolicyDetail(OfferPolicy policy) {
    return toJson(policy);
  }

  public String encodeCloseCampaignDetail(UUID campaignId) {
    Map<String, Object> detail = new LinkedHashMap<>();
    detail.put("campaignId", campaignId.toString());
    return toJson(detail);
  }

  public String encodeFinalizeGuardDetail(UUID customerId, UUID reservationId) {
    Map<String, Object> detail = new LinkedHashMap<>();
    detail.put("customerId", customerId.toString());
    detail.put("reservationId", reservationId.toString());
    return toJson(detail);
  }

  public String encodeTransferDetail(
      UUID transferId,
      UUID categoryId,
      UUID offerId,
      InventorySourceType sourceType,
      int quantity,
      int quotaQuantity,
      String sourceDebitProof) {
    Map<String, Object> detail = new LinkedHashMap<>();
    detail.put("transferId", transferId.toString());
    detail.put("categoryId", categoryId.toString());
    if (offerId != null) {
      detail.put("offerId", offerId.toString());
    }
    if (sourceType != null) {
      detail.put("sourceType", sourceType.name());
    }
    detail.put("quantity", quantity);
    detail.put("quotaQuantity", quotaQuantity);
    if (sourceDebitProof != null) {
      detail.put("sourceDebitProof", sourceDebitProof);
    }
    return toJson(detail);
  }

  public String encodeBindingDetail(String bindingKey, boolean revoke) {
    return encodeBindingDetail(bindingKey, revoke, null, null, null);
  }

  public String encodeBindingDetail(
      String bindingKey, boolean revoke, UUID customerId, UUID campaignId, Instant expiresAt) {
    Map<String, Object> detail = new LinkedHashMap<>();
    detail.put("bindingKey", bindingKey);
    detail.put("revoke", revoke);
    if (customerId != null) {
      detail.put("customerId", customerId.toString());
    }
    if (campaignId != null) {
      detail.put("campaignId", campaignId.toString());
    }
    if (expiresAt != null) {
      detail.put("expiresAtEpochMs", expiresAt.toEpochMilli());
    }
    return toJson(detail);
  }

  public static String encodePermitBindingValue(
      UUID customerId, UUID campaignId, Instant expiresAt) {
    if (customerId != null && campaignId != null && expiresAt != null) {
      return "ACTIVE|" + customerId + "|" + campaignId + "|" + expiresAt.toEpochMilli();
    }
    return "ACTIVE";
  }

  public String encodeReservationSnapshot(ReservationSnapshot snapshot) {
    return toJson(snapshot);
  }
}
