package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/** Maps incoming SQS campaign/offer JSON payloads into typed {@link OfferPolicy} value objects. */
final class InventoryCommandPayloadMapper {
  private final Clock clock;

  InventoryCommandPayloadMapper(Clock clock) {
    this.clock = clock;
  }

  OfferPolicy parseOfferPolicy(JsonNode o, UUID campId, UUID perfId) {
    Instant startsAt = Instant.parse(o.path("startsAt").asText(clock.instant().toString()));
    Instant endsAt = Instant.parse(o.path("endsAt").asText(startsAt.plusSeconds(86400).toString()));
    Instant lastSellableAt =
        o.hasNonNull("lastSellableAt") ? Instant.parse(o.get("lastSellableAt").asText()) : endsAt;
    Instant checkInClosesAt =
        o.hasNonNull("checkInClosesAt")
            ? Instant.parse(o.get("checkInClosesAt").asText())
            : endsAt.plusSeconds(7200);
    int custLimit = o.path("customerLimit").asInt(4);
    return new OfferPolicy(
        UUID.fromString(o.path("offerId").asText()),
        campId,
        perfId,
        UUID.fromString(o.path("categoryId").asText()),
        o.path("offerVersion").asLong(1L),
        o.path("priceMinorUnits").asLong(100_000L),
        o.path("currency").asText("VND"),
        InventorySourceType.valueOf(o.path("sourceType").asText("GENERAL")),
        o.hasNonNull("quantityCap") ? Integer.valueOf(o.get("quantityCap").asInt()) : null,
        startsAt,
        endsAt,
        lastSellableAt,
        checkInClosesAt,
        o.path("checkoutDurationSeconds").asInt(600),
        custLimit,
        o.path("performanceCustomerLimit").asInt(custLimit),
        o.path("requiresPermit").asBoolean(false),
        true);
  }
}
