package ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class RecordRescheduleBarrierAckHandler {
  private static final Set<String> REQUIRED_PARTICIPANTS =
      Set.of("INVENTORY", "TICKETING", "BOOKING");

  private final PerformanceRepository repository;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RecordRescheduleBarrierAckHandler(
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

  public RecordRescheduleBarrierAckResult handle(RecordRescheduleBarrierAckCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String participant =
        command.participant() == null ? "" : command.participant().trim().toUpperCase(Locale.ROOT);
    if (!REQUIRED_PARTICIPANTS.contains(participant)) {
      throw new PerformanceDomainException(
          "Unsupported reschedule barrier participant: " + command.participant());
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
                  msgId, participant, opId, "RescheduleBarrierAck:" + participant, now);
          if (!firstDelivery) {
            Set<String> acked =
                lifecyclePort.findAcknowledgedParticipants(performance.id().value(), "RESCHEDULE");
            return new RecordRescheduleBarrierAckResult(
                performance.id().value(),
                acked,
                true,
                acked.containsAll(REQUIRED_PARTICIPANTS),
                performance.updatedAt());
          }
          lifecyclePort.recordBarrierAck(
              performance.id().value(), "RESCHEDULE", participant, opId, 0, now);
          Set<String> acked =
              lifecyclePort.findAcknowledgedParticipants(performance.id().value(), "RESCHEDULE");
          boolean complete = acked.containsAll(REQUIRED_PARTICIPANTS);
          if (complete) {
            String payload =
                "{\"performanceId\":\""
                    + performance.id().value()
                    + "\",\"eventId\":\""
                    + performance.eventId().value()
                    + "\",\"operationId\":\""
                    + opId
                    + "\",\"version\":"
                    + performance.version()
                    + ",\"rescheduleBarrierComplete\":true,\"occurredAt\":\""
                    + now
                    + "\"}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                performance.id().value(),
                performance.version(),
                "PerformanceRescheduleBarrierCompleted",
                "KAFKA",
                "catalog.events",
                performance.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new RecordRescheduleBarrierAckResult(
              performance.id().value(), acked, false, complete, now);
        });
  }
}
