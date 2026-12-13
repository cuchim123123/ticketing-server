package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * Strictly validates and maps incoming SQS campaign/offer JSON payloads into typed {@link
 * OfferPolicy} value objects with zero fabricated commercial or cutoff defaults (AUD-12).
 */
final class InventoryCommandPayloadMapper {
  InventoryCommandPayloadMapper() {}

  OfferPolicy parseOfferPolicy(
      JsonNode o,
      JsonNode rootPayload,
      UUID campId,
      UUID perfId,
      Optional<PerformanceCutoffRecord> storedCutoffs) {
    if (o == null || !o.isObject()) {
      throw new IllegalArgumentException("Offer payload node must be a JSON object");
    }
    UUID offerId = requireUuid(o, "offerId");
    UUID categoryId = requireUuid(o, "categoryId");
    long offerVersion =
        o.hasNonNull("offerVersion")
            ? o.get("offerVersion").asLong(0L)
            : rootPayload != null ? rootPayload.path("revision").asLong(0L) : 0L;
    if (offerVersion < 1L) {
      throw new IllegalArgumentException("Offer missing positive offerVersion: " + offerId);
    }

    long priceMinorUnits = requireNonNegativeLong(o, "priceMinorUnits", "priceAmount", offerId);
    String currency = requireNonBlankText(o, null, "currency", offerId);
    InventorySourceType sourceType =
        InventorySourceType.valueOf(requireNonBlankText(o, null, "sourceType", offerId));
    Integer quantityCap =
        o.hasNonNull("quantityCap") ? Integer.valueOf(o.get("quantityCap").asInt()) : null;
    if (quantityCap != null && quantityCap < 0) {
      throw new IllegalArgumentException("Offer quantityCap cannot be negative: " + offerId);
    }

    Instant startsAt = requireInstant(o, rootPayload, "startsAt", offerId);
    Instant endsAt = requireInstant(o, rootPayload, "endsAt", offerId);
    Instant lastSellableAt =
        resolveOptionalInstant(o, rootPayload, "lastSellableAt")
            .or(() -> storedCutoffs.map(PerformanceCutoffRecord::lastSellableAt))
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "Missing authoritative lastSellableAt cutoff for performance " + perfId));
    Instant checkInClosesAt =
        resolveOptionalInstant(o, rootPayload, "checkInClosesAt")
            .or(() -> storedCutoffs.map(PerformanceCutoffRecord::checkInClosesAt))
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "Missing authoritative checkInClosesAt cutoff for performance " + perfId));

    int checkoutDurationSeconds =
        requirePositiveInt(o, rootPayload, "checkoutDurationSeconds", offerId);
    int customerLimit = requirePositiveInt(o, rootPayload, "customerLimit", offerId);
    int performanceCustomerLimit =
        o.hasNonNull("performanceCustomerLimit")
            ? o.get("performanceCustomerLimit").asInt(0)
            : (rootPayload != null && rootPayload.hasNonNull("performanceCustomerLimit")
                ? rootPayload.get("performanceCustomerLimit").asInt(0)
                : customerLimit);
    if (performanceCustomerLimit <= 0) {
      throw new IllegalArgumentException(
          "Offer performanceCustomerLimit must be positive: " + offerId);
    }

    boolean requiresPermit =
        o.hasNonNull("requiresPermit")
            ? o.get("requiresPermit").asBoolean()
            : (rootPayload != null
                && "CONTROLLED".equalsIgnoreCase(rootPayload.path("admissionMode").asText("")));

    String visibility =
        o.hasNonNull("visibility")
            ? o.get("visibility").asText().trim()
            : (rootPayload != null && rootPayload.hasNonNull("visibility")
                ? rootPayload.get("visibility").asText().trim()
                : "PUBLIC");
    if (!"PUBLIC".equalsIgnoreCase(visibility) && !"RESTRICTED".equalsIgnoreCase(visibility)) {
      throw new IllegalArgumentException("Invalid offer visibility: " + visibility);
    }
    Set<UUID> eligibleGroups = parseEligibleGroups(o, rootPayload);
    if ("RESTRICTED".equalsIgnoreCase(visibility) && eligibleGroups.isEmpty()) {
      throw new IllegalArgumentException(
          "RESTRICTED offer missing eligibleCustomerGroupIds: " + offerId);
    }

    return new OfferPolicy(
        offerId,
        campId,
        perfId,
        categoryId,
        offerVersion,
        priceMinorUnits,
        currency,
        sourceType,
        quantityCap,
        startsAt,
        endsAt,
        lastSellableAt,
        checkInClosesAt,
        checkoutDurationSeconds,
        customerLimit,
        performanceCustomerLimit,
        requiresPermit,
        true,
        visibility.toUpperCase(java.util.Locale.ROOT),
        eligibleGroups,
        null);
  }

  private static UUID requireUuid(JsonNode node, String field) {
    if (!node.hasNonNull(field) || node.get(field).asText("").isBlank()) {
      throw new IllegalArgumentException("Offer missing required UUID field: " + field);
    }
    return UUID.fromString(node.get(field).asText().trim());
  }

  private static long requireNonNegativeLong(
      JsonNode node, String primaryField, String aliasField, UUID offerId) {
    JsonNode value = node.hasNonNull(primaryField) ? node.get(primaryField) : node.get(aliasField);
    if (value == null || value.isNull() || !value.isNumber()) {
      throw new IllegalArgumentException("Offer missing numeric " + primaryField + ": " + offerId);
    }
    long parsed = value.asLong(-1L);
    if (parsed < 0L) {
      throw new IllegalArgumentException(
          "Offer " + primaryField + " must be non-negative: " + offerId);
    }
    return parsed;
  }

  private static String requireNonBlankText(
      JsonNode node, JsonNode fallback, String field, UUID offerId) {
    JsonNode value =
        node.hasNonNull(field)
            ? node.get(field)
            : (fallback != null && fallback.hasNonNull(field) ? fallback.get(field) : null);
    if (value == null || value.asText("").isBlank()) {
      throw new IllegalArgumentException("Offer missing required field " + field + ": " + offerId);
    }
    return value.asText().trim();
  }

  private static int requirePositiveInt(
      JsonNode node, JsonNode fallback, String field, UUID offerId) {
    JsonNode value =
        node.hasNonNull(field)
            ? node.get(field)
            : (fallback != null && fallback.hasNonNull(field) ? fallback.get(field) : null);
    if (value == null || !value.isNumber()) {
      throw new IllegalArgumentException("Offer missing numeric field " + field + ": " + offerId);
    }
    int parsed = value.asInt(0);
    if (parsed <= 0) {
      throw new IllegalArgumentException("Offer field " + field + " must be positive: " + offerId);
    }
    return parsed;
  }

  private static Instant requireInstant(
      JsonNode node, JsonNode fallback, String field, UUID offerId) {
    return resolveOptionalInstant(node, fallback, field)
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Offer missing required timestamp " + field + ": " + offerId));
  }

  private static Optional<Instant> resolveOptionalInstant(
      JsonNode node, JsonNode fallback, String field) {
    JsonNode value =
        node.hasNonNull(field)
            ? node.get(field)
            : (fallback != null && fallback.hasNonNull(field) ? fallback.get(field) : null);
    if (value == null || value.asText("").isBlank()) {
      return Optional.empty();
    }
    return Optional.of(Instant.parse(value.asText().trim()));
  }

  private static Set<UUID> parseEligibleGroups(JsonNode offerNode, JsonNode rootPayload) {
    JsonNode arr =
        offerNode.has("eligibleCustomerGroupIds")
                && offerNode.get("eligibleCustomerGroupIds").isArray()
            ? offerNode.get("eligibleCustomerGroupIds")
            : (rootPayload != null
                    && rootPayload.has("eligibleCustomerGroupIds")
                    && rootPayload.get("eligibleCustomerGroupIds").isArray()
                ? rootPayload.get("eligibleCustomerGroupIds")
                : null);
    if (arr == null) {
      return Set.of();
    }
    Set<UUID> groups = new LinkedHashSet<>();
    for (JsonNode entry : arr) {
      String text = entry.asText("").trim();
      if (!text.isEmpty()) {
        groups.add(UUID.fromString(text));
      }
    }
    return Set.copyOf(groups);
  }
}
