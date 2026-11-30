package ticketing.catalog.modules.performance.application.commands.configureticketcategory;

import java.time.Clock;
import java.util.Objects;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.entities.TicketCategory;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryCode;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class ConfigureTicketCategoryHandler {
  private final PerformanceRepository performanceRepository;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public ConfigureTicketCategoryHandler(
      PerformanceRepository performanceRepository,
      PerformanceIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.performanceRepository =
        Objects.requireNonNull(performanceRepository, "performanceRepository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ConfigureTicketCategoryResult handle(ConfigureTicketCategoryCommand command) {
    Objects.requireNonNull(command, "command required");
    PerformanceId performanceId = new PerformanceId(command.performanceId());
    CategoryCode code = CategoryCode.of(command.code());
    return transactions.execute(
        () -> {
          Performance performance =
              performanceRepository
                  .findById(performanceId)
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + performanceId.value()));
          CategoryId categoryId = idGenerator.nextCategoryId();
          performance.configureCategory(
              categoryId, code, command.name(), command.configuredCapacity(), clock.instant());
          Performance saved = performanceRepository.save(performance);
          TicketCategory created =
              saved.categories().stream()
                  .filter(c -> c.id().equals(categoryId))
                  .findFirst()
                  .orElseThrow(
                      () ->
                          new IllegalStateException(
                              "Saved category not present in persisted performance"));
          return new ConfigureTicketCategoryResult(
              created.id().value(),
              saved.id().value(),
              created.code().value(),
              created.name(),
              created.configuredCapacity(),
              created.status().name(),
              created.version(),
              created.createdAt());
        });
  }
}
