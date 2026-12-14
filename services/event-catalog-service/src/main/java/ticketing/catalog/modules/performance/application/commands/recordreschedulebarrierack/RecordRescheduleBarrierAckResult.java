package ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record RecordRescheduleBarrierAckResult(
    UUID performanceId,
    Set<String> acknowledgedParticipants,
    boolean duplicateDelivery,
    boolean barrierComplete,
    Instant updatedAt) {
  public RecordRescheduleBarrierAckResult {
    acknowledgedParticipants =
        acknowledgedParticipants == null ? Set.of() : Set.copyOf(acknowledgedParticipants);
  }
}
