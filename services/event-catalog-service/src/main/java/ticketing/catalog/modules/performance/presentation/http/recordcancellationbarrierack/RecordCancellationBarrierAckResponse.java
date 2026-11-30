package ticketing.catalog.modules.performance.presentation.http.recordcancellationbarrierack;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record RecordCancellationBarrierAckResponse(
    UUID performanceId,
    String status,
    Set<String> acknowledgedParticipants,
    boolean duplicateDelivery,
    boolean cancellationEffective,
    boolean financialResolutionComplete,
    int sealedReservationCount,
    Instant updatedAt) {
  public RecordCancellationBarrierAckResponse {
    acknowledgedParticipants = Set.copyOf(acknowledgedParticipants);
  }
}
