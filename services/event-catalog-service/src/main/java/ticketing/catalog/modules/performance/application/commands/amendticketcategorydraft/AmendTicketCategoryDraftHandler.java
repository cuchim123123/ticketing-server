package ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.entities.TicketCategory;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryStatus;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class AmendTicketCategoryDraftHandler {
  private final PerformanceRepository performanceRepository;
  private final TransactionRunner transactions;
  private final Clock clock;

  public AmendTicketCategoryDraftHandler(
      PerformanceRepository performanceRepository, TransactionRunner transactions, Clock clock) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public AmendTicketCategoryDraftResult handle(AmendTicketCategoryDraftCommand command) {
    Objects.requireNonNull(command, "command required");
    CategoryId categoryId = new CategoryId(command.categoryId());
    CategoryStatus nextStatus = parseStatus(command.status());
    return transactions.execute(
        () -> {
          Performance performance =
              performanceRepository
                  .findByCategoryId(categoryId)
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Ticket category not found: " + categoryId.value()));
          performance.amendCategoryDraft(
              categoryId,
              command.name(),
              command.configuredCapacity(),
              nextStatus,
              clock.instant());
          Performance saved = performanceRepository.save(performance);
          TicketCategory updated =
              saved.categories().stream()
                  .filter(c -> c.id().equals(categoryId))
                  .findFirst()
                  .orElseThrow(
                      () ->
                          new IllegalStateException(
                              "Updated category not present in persisted performance"));
          return new AmendTicketCategoryDraftResult(
              updated.id().value(),
              saved.id().value(),
              updated.code().value(),
              updated.name(),
              updated.configuredCapacity(),
              updated.status().name(),
              updated.version(),
              updated.updatedAt());
        });
  }

  private static CategoryStatus parseStatus(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return CategoryStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new PerformanceDomainException("Invalid category status: " + raw);
    }
  }
}
