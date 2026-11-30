package ticketing.admission.modules.waitingroom.application.commands.openwaitingroom;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record OpenWaitingRoomCommand(
    UUID campaignId,
    String queueOrderPolicy,
    Instant prequeueOpensAt,
    Instant salesStartsAt,
    Instant salesEndsAt,
    Integer permitTtlSeconds) {
  public OpenWaitingRoomCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
    Objects.requireNonNull(queueOrderPolicy, "queueOrderPolicy required");
    Objects.requireNonNull(salesStartsAt, "salesStartsAt required");
    Objects.requireNonNull(salesEndsAt, "salesEndsAt required");
  }
}
