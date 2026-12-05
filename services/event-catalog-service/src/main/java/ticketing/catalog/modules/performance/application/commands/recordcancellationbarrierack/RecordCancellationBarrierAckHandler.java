package ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class RecordCancellationBarrierAckHandler {
  private static final Set<String> REQUIRED_PARTICIPANTS =
      Set.of("ADMISSION", "INVENTORY", "PAYMENT", "TICKETING", "CAMPAIGN");
  private final PerformanceRepository repository;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RecordCancellationBarrierAckHandler(
      PerformanceRepository repository,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.lifecyclePort = Objects.requireNonNull(lifecyclePort, "lifecyclePort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public RecordCancellationBarrierAckResult handle(RecordCancellationBarrierAckCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String participant =
        command.participant() == null ? "" : command.participant().trim().toUpperCase(Locale.ROOT);
    if (!REQUIRED_PARTICIPANTS.contains(participant)) {
      throw new PerformanceDomainException(
          "Unsupported cancellation barrier participant: " + command.participant());
    }
    if (command.sealedReservationCount() < 0) {
      throw new PerformanceDomainException("sealedReservationCount must be >= 0");
    }
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextMessageId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    return transactions.execute(
        () -> {
          Performance performance =
              repository
                  .findByIdForUpdate(new PerformanceId(command.performanceId()))
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + command.performanceId()));
          boolean firstDelivery =
              lifecyclePort.recordInboxOnce(
                  msgId, participant, opId, "CancellationBarrierAck:" + participant, now);
          if (!firstDelivery) {
            Set<String> acked =
                lifecyclePort.findAcknowledgedParticipants(performance.id().value(), "CANCEL");
            int sealed =
                lifecyclePort.sumSealedReservationCount(performance.id().value(), "CANCEL");
            return new RecordCancellationBarrierAckResult(
                performance.id().value(),
                performance.status().name(),
                acked,
                true,
                performance.status() == PerformanceStatus.CANCELLED,
                false,
                sealed,
                performance.updatedAt());
          }
          lifecyclePort.recordBarrierAck(
              performance.id().value(),
              "CANCEL",
              participant,
              opId,
              command.sealedReservationCount(),
              command.sealedReservationIds(),
              now);
          Set<String> acked =
              lifecyclePort.findAcknowledgedParticipants(performance.id().value(), "CANCEL");
          int totalSealed =
              lifecyclePort.sumSealedReservationCount(performance.id().value(), "CANCEL");
          Performance saved = performance;
          if (performance.status() == PerformanceStatus.CANCELLATION_PENDING
              && acked.containsAll(REQUIRED_PARTICIPANTS)) {
            performance.completeCancellation(now);
            saved = repository.save(performance);
            List<UUID> sealedIds =
                lifecyclePort.collectSealedReservationIds(saved.id().value(), "CANCEL");
            String sealedIdsArray =
                sealedIds.stream()
                    .map(id -> "\"" + id + "\"")
                    .collect(Collectors.joining(",", "[", "]"));
            String payload =
                "{\"performanceId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId().value()
                    + "\",\"sealedReservationCount\":"
                    + totalSealed
                    + ",\"sealedReservationIds\":"
                    + sealedIdsArray
                    + ",\"cancellationEffective\":true,\"financialResolutionComplete\":false}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "StartOrganizerCancellationRefunds",
                "SQS",
                "booking.commands.fifo",
                "performance:" + saved.id().value(),
                opId,
                opId,
                payload,
                now);
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "PerformanceCancelled",
                "KAFKA",
                "catalog.events",
                saved.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new RecordCancellationBarrierAckResult(
              saved.id().value(),
              saved.status().name(),
              acked,
              false,
              saved.status() == PerformanceStatus.CANCELLED,
              false,
              totalSealed,
              saved.updatedAt());
        });
  }
}
