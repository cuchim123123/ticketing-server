package ticketing.admission.modules.waitingroom.application.commands.openwaitingroom;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public record OpenWaitingRoomCommand(
    UUID campaignId,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Instant salesStartsAt,
    Instant salesEndsAt,
    Integer permitTtlSeconds,
    String visibility,
    Set<String> eligibleGroupIds) {
  public OpenWaitingRoomCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(queueOrderPolicy, "queueOrderPolicy required");
    Objects.requireNonNull(salesStartsAt, "salesStartsAt required");
    Objects.requireNonNull(salesEndsAt, "salesEndsAt required");
    visibility = (visibility == null || visibility.isBlank()) ? "PUBLIC" : visibility.trim();
    eligibleGroupIds = eligibleGroupIds == null ? Set.of() : Set.copyOf(eligibleGroupIds);
  }

  public OpenWaitingRoomCommand(
      UUID campaignId,
      String queueOrderPolicy,
      Instant prequeueOpensAt,
      Instant salesStartsAt,
      Instant salesEndsAt,
      Integer permitTtlSeconds) {
    this(
        campaignId,
        queueOrderPolicy,
        prequeueOpensAt,
        salesStartsAt,
        salesEndsAt,
        permitTtlSeconds,
        "PUBLIC",
        Set.of());
  }
}
