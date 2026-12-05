package ticketing.catalog.modules.performance.application.commands.completeperformancepublication;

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
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class CompletePerformancePublicationHandler {
  private static final Set<String> REQUIRED_PARTICIPANTS = Set.of("INVENTORY", "TICKETING");

  private final PerformanceRepository repository;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CompletePerformancePublicationHandler(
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

  public CompletePerformancePublicationResult handle(
      CompletePerformancePublicationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID msgId = command.messageId() != null ? command.messageId() : idGenerator.nextMessageId();
    UUID opId = command.operationId() != null ? command.operationId() : msgId;
    String producer =
        command.producer() == null || command.producer().isBlank()
            ? "inventory-reservation-service"
            : command.producer();
    String participant = normalizeParticipant(producer);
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
                  msgId, producer, opId, "PublicationAck:" + participant, now);
          if (!firstDelivery) {
            return new CompletePerformancePublicationResult(
                performance.id().value(),
                performance.status().name(),
                true,
                performance.updatedAt());
          }
          lifecyclePort.recordBarrierAck(
              performance.id().value(), "PUBLISH", participant, opId, 0, now);
          Set<String> acked =
              lifecyclePort.findAcknowledgedParticipants(performance.id().value(), "PUBLISH");
          Performance saved = performance;
          if (performance.status() == PerformanceStatus.PUBLISHING
              && acked.containsAll(REQUIRED_PARTICIPANTS)) {
            performance.completePublication(now);
            saved = repository.save(performance);
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "PerformancePublished",
                "KAFKA",
                "catalog.events",
                saved.id().value().toString(),
                opId,
                opId,
                "{\"performanceId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId().value()
                    + "\",\"status\":\"PUBLISHED\"}",
                now);
          }
          return new CompletePerformancePublicationResult(
              saved.id().value(), saved.status().name(), false, saved.updatedAt());
        });
  }

  private static String normalizeParticipant(String raw) {
    String upper = raw.trim().toUpperCase(Locale.ROOT);
    if (upper.contains("TICKETING")) {
      return "TICKETING";
    }
    return "INVENTORY";
  }
}
