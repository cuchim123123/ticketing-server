package ticketing.catalog.modules.performance.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.models.OutboxEntrySummary;

public interface PerformanceLifecyclePort {
  boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now);

  void enqueueOutbox(
      UUID id,
      String aggregateType,
      UUID aggregateId,
      long aggregateVersion,
      String eventType,
      String destinationType,
      String topicOrQueue,
      String partitionOrGroupKey,
      UUID operationId,
      UUID correlationId,
      String payloadJson,
      Instant now);

  void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      Instant now);

  default void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      List<UUID> sealedReservationIds,
      Instant now) {
    recordBarrierAck(
        performanceId, barrierType, participant, operationId, sealedReservationCount, now);
  }

  Set<String> findAcknowledgedParticipants(UUID performanceId, String barrierType);

  int sumSealedReservationCount(UUID performanceId, String barrierType);

  default List<UUID> collectSealedReservationIds(UUID performanceId, String barrierType) {
    return List.of();
  }

  List<OutboxEntrySummary> listOutboxEventsForAggregate(UUID aggregateId);
}
