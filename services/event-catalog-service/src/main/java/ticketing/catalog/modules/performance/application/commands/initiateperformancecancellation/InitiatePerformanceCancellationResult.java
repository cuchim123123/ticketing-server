package ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

public record InitiatePerformanceCancellationResult(
    UUID performanceId,
    String status,
    UUID operationId,
    Set<String> requiredBarrierParticipants,
    boolean cancellationEffective,
    boolean financialResolutionComplete,
    Instant updatedAt) {
  public InitiatePerformanceCancellationResult {
    requiredBarrierParticipants = Set.copyOf(requiredBarrierParticipants);
  }
}
