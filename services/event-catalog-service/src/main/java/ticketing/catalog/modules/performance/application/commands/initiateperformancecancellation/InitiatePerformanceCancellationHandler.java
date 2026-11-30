package ticketing.catalog.modules.performance.application.commands.initiateperformancecancellation;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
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

public final class InitiatePerformanceCancellationHandler {
  private final PerformanceRepository repository;
  private final PerformanceLifecyclePort lifecyclePort;
  private final PerformanceIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public InitiatePerformanceCancellationHandler(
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

  public InitiatePerformanceCancellationResult handle(
      InitiatePerformanceCancellationCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    UUID opId = command.operationId() != null ? command.operationId() : idGenerator.nextMessageId();
    String reason =
        command.reason() == null || command.reason().isBlank()
            ? "ORGANIZER_CANCELLED"
            : command.reason().trim();
    return transactions.execute(
        () -> {
          Performance performance =
              repository
                  .findById(new PerformanceId(command.performanceId()))
                  .orElseThrow(
                      () ->
                          new PerformanceNotFoundException(
                              "Performance not found: " + command.performanceId()));
          boolean firstInitiation =
              performance.status() != PerformanceStatus.CANCELLATION_PENDING
                  && performance.status() != PerformanceStatus.CANCELLED;
          performance.initiateCancellation(now);
          Performance saved = repository.save(performance);
          if (firstInitiation) {
            String groupKey = "performance:" + saved.id().value();
            String payload =
                "{\"performanceId\":\""
                    + saved.id().value()
                    + "\",\"eventId\":\""
                    + saved.eventId().value()
                    + "\",\"reason\":\""
                    + reason.replace("\"", "")
                    + "\"}";
            for (Map.Entry<String, String> target :
                List.of(
                    Map.entry("CloseWaitingRoomForPerformance", "admission.commands.fifo"),
                    Map.entry("FreezeAndEnumeratePerformance", "inventory.commands.fifo"),
                    Map.entry("ClosePerformancePaymentGate", "payment.commands.fifo"),
                    Map.entry("ClosePerformanceCheckInGate", "ticketing.commands.fifo"),
                    Map.entry("CancelPerformanceCampaigns", "campaign.commands.fifo"))) {
              lifecyclePort.enqueueOutbox(
                  idGenerator.nextMessageId(),
                  "Performance",
                  saved.id().value(),
                  saved.version(),
                  target.getKey(),
                  "SQS",
                  target.getValue(),
                  groupKey,
                  opId,
                  opId,
                  payload,
                  now);
            }
            lifecyclePort.enqueueOutbox(
                idGenerator.nextMessageId(),
                "Performance",
                saved.id().value(),
                saved.version(),
                "PerformanceCancellationInitiated",
                "KAFKA",
                "catalog.events",
                saved.id().value().toString(),
                opId,
                opId,
                payload,
                now);
          }
          return new InitiatePerformanceCancellationResult(
              saved.id().value(),
              saved.status().name(),
              opId,
              Set.of("ADMISSION", "INVENTORY", "PAYMENT", "TICKETING", "CAMPAIGN"),
              saved.status() == PerformanceStatus.CANCELLED,
              false,
              saved.updatedAt());
        });
  }
}
