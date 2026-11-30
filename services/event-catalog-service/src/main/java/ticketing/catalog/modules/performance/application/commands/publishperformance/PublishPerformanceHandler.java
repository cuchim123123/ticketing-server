package ticketing.catalog.modules.performance.application.commands.publishperformance;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class PublishPerformanceHandler {
  private final PerformanceRepository repository;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public PublishPerformanceHandler(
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

  public PublishPerformanceResult handle(PublishPerformanceCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID operationId =
        command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    return transactions.execute(
        () -> {
          Performance performance =
              repository
                  .findById(new PerformanceId(command.performanceId()))
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + command.performanceId()));
          boolean wasDraft = performance.status() == PerformanceStatus.DRAFT;
          performance.startPublishing(now);
          Performance saved = repository.save(performance);
          int activeCount =
              (int)
                  saved.categories().stream()
                      .filter(c -> c.status() == CategoryStatus.ACTIVE)
                      .count();
          if (wasDraft) {
            String payload =
                "{\"performanceId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId().value()
                    + "\",\"activeCategories\":"
                    + activeCount
                    + "}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "InitializeInventory",
                "SQS",
                "inventory.commands.fifo",
                "performance:" + saved.id().value(),
                operationId,
                operationId,
                payload,
                now);
          }
          return new PublishPerformanceResult(
              saved.id().value(),
              saved.status().name(),
              operationId,
              activeCount,
              saved.updatedAt());
        });
  }
}
