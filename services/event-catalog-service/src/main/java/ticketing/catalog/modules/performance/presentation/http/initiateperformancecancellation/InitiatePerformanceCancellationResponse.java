package ticketing.catalog.modules.performance.presentation.http.initiateperformancecancellation;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record InitiatePerformanceCancellationResponse(
    UUID performanceId,
    String status,
    UUID operationId,
    Set<String> requiredBarrierParticipants,
    boolean cancellationEffective,
    boolean financialResolutionComplete,
    Instant updatedAt) {
  public InitiatePerformanceCancellationResponse {
    requiredBarrierParticipants = Set.copyOf(requiredBarrierParticipants);
  }
}
