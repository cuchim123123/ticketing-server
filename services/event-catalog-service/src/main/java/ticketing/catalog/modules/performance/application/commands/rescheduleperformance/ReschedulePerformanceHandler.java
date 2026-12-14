package ticketing.catalog.modules.performance.application.commands.rescheduleperformance;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceConflictException;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.exceptions.ReferenceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class ReschedulePerformanceHandler {
  private final PerformanceRepository repository;
  private final CatalogReferenceReader referenceReader;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ReschedulePerformanceHandler(
      PerformanceRepository repository,
      CatalogReferenceReader referenceReader,
      PerformanceLifecyclePort lifecyclePort,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.referenceReader = Objects.requireNonNull(referenceReader, "referenceReader required");
    this.lifecyclePort = Objects.requireNonNull(lifecyclePort, "lifecyclePort required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ReschedulePerformanceResult handle(ReschedulePerformanceCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    return transactions.execute(
        () -> {
          Performance performance =
              repository
                  .findById(new PerformanceId(command.performanceId()))
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + command.performanceId()));
          CatalogVenueId targetVenue =
              command.venueId() != null
                  ? new CatalogVenueId(command.venueId())
                  : performance.venueId();
          if (!referenceReader.venueExists(targetVenue)) {
            throw new ReferenceNotFoundException("Venue not found: " + targetVenue.value());
          }
          PerformanceWindow targetWindow =
              new PerformanceWindow(
                  command.startsAt() != null ? command.startsAt() : performance.window().startsAt(),
                  command.endsAt() != null ? command.endsAt() : performance.window().endsAt());
          boolean cancellationEnabled =
              command.cancellationEnabled() != null
                  ? command.cancellationEnabled()
                  : performance.policy().cancellationEnabled();
          Instant cancellationDeadline =
              cancellationEnabled
                  ? (command.cancellationDeadline() != null
                      ? command.cancellationDeadline()
                      : performance.policy().cancellationDeadline())
                  : null;
          PerformancePolicy targetPolicy =
              new PerformancePolicy(
                  command.lastSellableAt() != null
                      ? command.lastSellableAt()
                      : performance.policy().lastSellableAt(),
                  command.checkInOpensAt() != null
                      ? command.checkInOpensAt()
                      : performance.policy().checkInOpensAt(),
                  command.checkInClosesAt() != null
                      ? command.checkInClosesAt()
                      : performance.policy().checkInClosesAt(),
                  cancellationEnabled,
                  cancellationDeadline);
          for (Performance other : repository.findScheduledAtVenue(targetVenue)) {
            if (!other.id().equals(performance.id()) && other.window().overlaps(targetWindow)) {
              throw new PerformanceConflictException(
                  "Venue schedule overlaps with performance " + other.id().value());
            }
          }
          performance.reschedule(targetVenue, targetWindow, targetPolicy, now);
          Performance saved = repository.save(performance);
          if (saved.status() == PerformanceStatus.PUBLISHED) {
            String cancelDeadlineJson =
                saved.policy().cancellationDeadline() != null
                    ? "\"" + saved.policy().cancellationDeadline() + "\""
                    : "null";
            String payload =
                "{\"performanceId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId().value()
                    + "\",\"startsAt\":\""
                    + saved.window().startsAt()
                    + "\",\"endsAt\":\""
                    + saved.window().endsAt()
                    + "\",\"lastSellableAt\":\""
                    + saved.policy().lastSellableAt()
                    + "\",\"checkInOpensAt\":\""
                    + saved.policy().checkInOpensAt()
                    + "\",\"checkInClosesAt\":\""
                    + saved.policy().checkInClosesAt()
                    + "\",\"cancellationEnabled\":"
                    + saved.policy().cancellationEnabled()
                    + ",\"cancellationDeadline\":"
                    + cancelDeadlineJson
                    + ",\"version\":"
                    + saved.version()
                    + "}";
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "PreparePerformancePolicyRevision",
                "SQS",
                "inventory.commands.fifo",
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
                "UpdatePerformanceGateWindow",
                "SQS",
                "ticketing.commands.fifo",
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
                "UpdatePerformanceDeadlines",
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
                "PerformanceRescheduled",
                "KAFKA",
                "catalog.events",
                saved.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new ReschedulePerformanceResult(
              saved.id().value(),
              saved.venueId().value(),
              saved.window().startsAt(),
              saved.window().endsAt(),
              saved.policy().lastSellableAt(),
              saved.policy().checkInOpensAt(),
              saved.policy().checkInClosesAt(),
              saved.status().name(),
              saved.version(),
              saved.updatedAt());
        });
  }
}
