package ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record RecordCancellationBarrierAckResult(
    UUID performanceId,
    String status,
    Set<String> acknowledgedParticipants,
    boolean duplicateDelivery,
    boolean cancellationEffective,
    boolean financialResolutionComplete,
    int sealedReservationCount,
    Instant updatedAt) {
  public RecordCancellationBarrierAckResult {
    acknowledgedParticipants = Set.copyOf(acknowledgedParticipants);
  }
}
