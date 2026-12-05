package ticketing.catalog.modules.performance.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.catalog.modules.performance.application.models.OutboxEntrySummary;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;

public final class JpaPerformanceLifecycleAdapter implements PerformanceLifecyclePort {
  private final SpringDataCatalogOutboxRepository outboxRepository;
  private final SpringDataCatalogInboxRepository inboxRepository;
  private final SpringDataPerformanceBarrierRepository barrierRepository;

  public JpaPerformanceLifecycleAdapter(
      SpringDataCatalogOutboxRepository outboxRepository,
      SpringDataCatalogInboxRepository inboxRepository,
      SpringDataPerformanceBarrierRepository barrierRepository) {
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.barrierRepository =
        Objects.requireNonNull(barrierRepository, "barrierRepository required");
  }

  @Override
  public boolean recordInboxOnce(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    if (inboxRepository.existsById(messageId)) {
      return false;
    }
    inboxRepository.saveAndFlush(
        new CatalogInboxJpaEntity(messageId, producer, operationId, messageType, now));
    return true;
  }

  @Override
  public void enqueueOutbox(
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
      Instant now) {
    outboxRepository.saveAndFlush(
        new CatalogOutboxJpaEntity(
            id,
            aggregateType,
            aggregateId,
            aggregateVersion,
            eventType,
            destinationType,
            topicOrQueue,
            partitionOrGroupKey,
            operationId,
            correlationId,
            payloadJson,
            now));
  }

  @Override
  public void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      Instant now) {
    recordBarrierAck(
        performanceId,
        barrierType,
        participant,
        operationId,
        sealedReservationCount,
        List.of(),
        now);
  }

  @Override
  public void recordBarrierAck(
      UUID performanceId,
      String barrierType,
      String participant,
      UUID operationId,
      int sealedReservationCount,
      List<UUID> sealedReservationIds,
      Instant now) {
    PerformanceBarrierJpaEntity.BarrierKey key =
        new PerformanceBarrierJpaEntity.BarrierKey(performanceId, barrierType, participant);
    if (barrierRepository.existsById(key)) {
      return;
    }
    String idsJson =
        (sealedReservationIds == null || sealedReservationIds.isEmpty())
            ? null
            : sealedReservationIds.stream().map(UUID::toString).collect(Collectors.joining(","));
    barrierRepository.saveAndFlush(
        new PerformanceBarrierJpaEntity(
            performanceId,
            barrierType,
            participant,
            operationId,
            sealedReservationCount,
            idsJson,
            now));
  }

  @Override
  public Set<String> findAcknowledgedParticipants(UUID performanceId, String barrierType) {
    return barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType).stream()
        .map(PerformanceBarrierJpaEntity::getParticipant)
        .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public int sumSealedReservationCount(UUID performanceId, String barrierType) {
    return barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType).stream()
        .mapToInt(PerformanceBarrierJpaEntity::getSealedReservationCount)
        .sum();
  }

  @Override
  public List<UUID> collectSealedReservationIds(UUID performanceId, String barrierType) {
    java.util.LinkedHashSet<UUID> all = new java.util.LinkedHashSet<>();
    for (PerformanceBarrierJpaEntity row :
        barrierRepository.findByPerformanceIdAndBarrierType(performanceId, barrierType)) {
      String raw = row.getSealedReservationIdsJson();
      if (raw != null && !raw.isBlank()) {
        for (String token : raw.split(",")) {
          String clean = token.trim();
          if (!clean.isEmpty()) {
            all.add(UUID.fromString(clean));
          }
        }
      }
    }
    return List.copyOf(all);
  }

  @Override
  public List<OutboxEntrySummary> listOutboxEventsForAggregate(UUID aggregateId) {
    return outboxRepository.findByAggregateIdOrderByOccurredAtAsc(aggregateId).stream()
        .map(
            row ->
                new OutboxEntrySummary(
                    row.getId(),
                    row.getEventType(),
                    row.getDestinationType(),
                    row.getTopicOrQueue(),
                    row.getPartitionOrGroupKey(),
                    row.getOperationId(),
                    row.getPayloadJson(),
                    row.getStatus(),
                    row.getOccurredAt()))
        .toList();
  }
}
