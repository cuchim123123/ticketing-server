package ticketing.catalog.modules.performance.application.commands.createperformance;

import java.time.Clock;
import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceConflictException;
import ticketing.catalog.modules.performance.application.exceptions.ReferenceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class CreatePerformanceHandler {
  private final PerformanceRepository performanceRepository;
  private final CatalogReferenceReader referenceReader;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CreatePerformanceHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
    this.referenceReader = Objects.requireNonNull(referenceReader, "referenceReader required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public CreatePerformanceResult handle(CreatePerformanceCommand command) {
    Objects.requireNonNull(command, "command required");
    CatalogEventId eventId = new CatalogEventId(command.eventId());
    CatalogVenueId venueId = new CatalogVenueId(command.venueId());
    PerformanceWindow window = new PerformanceWindow(command.startsAt(), command.endsAt());
    PerformancePolicy policy =
        PerformancePolicy.create(
            window.startsAt(),
            command.lastSellableAt(),
            command.checkInOpensAt(),
            command.checkInClosesAt(),
            command.cancellationEnabled(),
            command.cancellationDeadline());
    return transactions.execute(
        () -> {
          if (!referenceReader.eventExists(eventId)) {
            throw new ReferenceNotFoundException("Event not found: " + eventId.value());
          }
          if (!referenceReader.venueExists(venueId)) {
            throw new ReferenceNotFoundException("Venue not found: " + venueId.value());
          }
          boolean overlaps =
              performanceRepository.findScheduledAtVenue(venueId).stream()
                  .anyMatch(existing -> existing.window().overlaps(window));
          if (overlaps) {
            throw new PerformanceConflictException(
                "Performance schedule overlaps an existing performance at venue "
                    + venueId.value());
          }
          Performance saved =
              performanceRepository.save(
                  Performance.createDraft(
                      idGenerator.nextPerformanceId(),
                      eventId,
                      venueId,
                      window,
                      policy,
                      clock.instant()));
          return new CreatePerformanceResult(
              saved.id().value(),
              saved.eventId().value(),
              saved.venueId().value(),
              saved.window().startsAt(),
              saved.window().endsAt(),
              saved.policy().lastSellableAt(),
              saved.policy().checkInOpensAt(),
              saved.policy().checkInClosesAt(),
              saved.policy().cancellationEnabled(),
              saved.policy().cancellationDeadline(),
              saved.status().name(),
              saved.version(),
              saved.createdAt());
        });
  }
}
