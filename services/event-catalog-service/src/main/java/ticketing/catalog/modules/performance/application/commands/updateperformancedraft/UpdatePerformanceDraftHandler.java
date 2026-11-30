package ticketing.catalog.modules.performance.application.commands.updateperformancedraft;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceConflictException;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.exceptions.ReferenceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class UpdatePerformanceDraftHandler {
  private final PerformanceRepository performanceRepository;
  private final CatalogReferenceReader referenceReader;
  private final TransactionRunner transactions;
  private final Clock clock;

  public UpdatePerformanceDraftHandler(
      PerformanceRepository performanceRepository,
      CatalogReferenceReader referenceReader,
      TransactionRunner transactions,
      Clock clock) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
    this.referenceReader = Objects.requireNonNull(referenceReader, "referenceReader required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public UpdatePerformanceDraftResult handle(UpdatePerformanceDraftCommand command) {
    Objects.requireNonNull(command, "command required");
    PerformanceId performanceId = new PerformanceId(command.performanceId());
    return transactions.execute(
        () -> {
          Performance performance =
              performanceRepository
                  .findById(performanceId)
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + performanceId.value()));
          CatalogVenueId nextVenue =
              command.venueId() != null
                  ? new CatalogVenueId(command.venueId())
                  : performance.venueId();
          if (command.venueId() != null && !referenceReader.venueExists(nextVenue)) {
            throw new ReferenceNotFoundException("Venue not found: " + nextVenue.value());
          }
          Instant nextStartsAt =
              command.startsAt() != null ? command.startsAt() : performance.window().startsAt();
          Instant nextEndsAt =
              command.endsAt() != null ? command.endsAt() : performance.window().endsAt();
          PerformanceWindow nextWindow = new PerformanceWindow(nextStartsAt, nextEndsAt);

          boolean nextCancelEnabled =
              command.cancellationEnabled() != null
                  ? command.cancellationEnabled()
                  : performance.policy().cancellationEnabled();
          Instant nextCancelDeadline =
              nextCancelEnabled
                  ? (command.cancellationDeadline() != null
                      ? command.cancellationDeadline()
                      : performance.policy().cancellationDeadline())
                  : null;
          PerformancePolicy nextPolicy =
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
                  nextCancelEnabled,
                  nextCancelDeadline);

          boolean overlaps =
              performanceRepository.findScheduledAtVenue(nextVenue).stream()
                  .filter(other -> !other.id().equals(performanceId))
                  .anyMatch(other -> other.window().overlaps(nextWindow));
          if (overlaps) {
            throw new PerformanceConflictException(
                "Updated performance schedule overlaps an existing performance at venue "
                    + nextVenue.value());
          }

          performance.amendDraft(nextVenue, nextWindow, nextPolicy, clock.instant());
          Performance saved = performanceRepository.save(performance);
          return new UpdatePerformanceDraftResult(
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
              saved.updatedAt());
        });
  }
}
