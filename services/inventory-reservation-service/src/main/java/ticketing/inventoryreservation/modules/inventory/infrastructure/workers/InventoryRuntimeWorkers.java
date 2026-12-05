package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;

/**
 * Thin lifecycle coordinator scheduling bounded background inventory workers: persistence handoff,
 * durable outbox relay, incoming SQS command dispatcher, and conditional lease heartbeats.
 */
public final class InventoryRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryRuntimeWorkers.class);

  private final boolean enabled;
  private final ProcessHandoffHandler processHandoffHandler;
  private final InventoryOutboxRelayWorker outboxRelayWorker;
  private final InventoryCommandDispatcherWorker commandDispatcherWorker;
  private final LaneOwnershipPort ownership;
  private final Clock clock;
  private final int leaseSeconds;
  private final ScheduledThreadPoolExecutor executor;

  public InventoryRuntimeWorkers(
      boolean enabled,
      ProcessHandoffHandler processHandoffHandler,
      InitializeInventoryHandler initializeInventoryHandler,
      ConfigurePolicyHandler configurePolicyHandler,
      CommitReservationHandler commitReservationHandler,
      FinalizeGuardHandler finalizeGuardHandler,
      ReleaseReservationHandler releaseReservationHandler,
      RestoreOrRetireHandler restoreOrRetireHandler,
      ExecuteEscrowTransferHandler executeEscrowTransferHandler,
      RecoverLaneHandler recoverLaneHandler,
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      String eventsTopic,
      int leaseSeconds) {
    this.enabled = enabled;
    this.processHandoffHandler =
        Objects.requireNonNull(processHandoffHandler, "processHandoffHandler required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.leaseSeconds = Math.max(30, leaseSeconds);

    SqsQueueEnvelopeSupport sqsSupport = new SqsQueueEnvelopeSupport(sqsClient, objectMapper);
    this.outboxRelayWorker =
        new InventoryOutboxRelayWorker(
            journalStore,
            kafkaTemplate,
            sqsSupport,
            objectMapper,
            bookingCommandsQueueName,
            eventsTopic);
    this.commandDispatcherWorker =
        new InventoryCommandDispatcherWorker(
            initializeInventoryHandler,
            configurePolicyHandler,
            commitReservationHandler,
            finalizeGuardHandler,
            releaseReservationHandler,
            restoreOrRetireHandler,
            executeEscrowTransferHandler,
            recoverLaneHandler,
            laneEngine,
            journalStore,
            ownership,
            sqsSupport,
            objectMapper,
            clock,
            commandsQueueName,
            bookingCommandsQueueName,
            catalogRepliesQueueName,
            campaignRepliesQueueName,
            this.leaseSeconds,
            this::runPersistenceStep);
    this.executor = new ScheduledThreadPoolExecutor(8, new WorkerThreadFactory());
    this.executor.setRemoveOnCancelPolicy(true);
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    long heartbeatSec = Math.max(5L, Math.min(15L, leaseSeconds / 3L));
    executor.scheduleWithFixedDelay(this::runPersistenceStep, 50, 15, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runPersistenceStep, 60, 15, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runPersistenceStep, 70, 15, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runPersistenceStep, 80, 15, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runOutboxRelayStep, 150, 50, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runCommandsConsumerStep, 200, 100, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::runLeaseHeartbeatStep, heartbeatSec, heartbeatSec, TimeUnit.SECONDS);
    LOGGER.info(
        "InventoryRuntimeWorkers started (owner={}, heartbeat={}s)",
        ownership.ownerInstanceId(),
        heartbeatSec);
  }

  @PreDestroy
  public void stop() {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }

  public void runLeaseHeartbeatStep() {
    try {
      ownership.renewOwnedActiveLeases(clock.instant(), leaseSeconds);
    } catch (Throwable ex) {
      LOGGER.warn("Lease heartbeat renewal cycle error: {}", ex.getMessage());
    }
  }

  public void runPersistenceStep() {
    try {
      for (int round = 0; round < 20; round++) {
        var res = processHandoffHandler.execute(new ProcessHandoffCommand(10));
        int total =
            res.appliedBatches()
                + res.duplicateBatches()
                + res.sealsProcessed()
                + res.poisonStaged();
        if (total == 0) {
          break;
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Persistence handoff worker cycle error: {}", ex.getMessage());
    }
  }

  public void runOutboxRelayStep() {
    outboxRelayWorker.runRelayStep();
  }

  public void runCommandsConsumerStep() {
    commandDispatcherWorker.runCommandsStep();
  }

  private static final class WorkerThreadFactory implements ThreadFactory {
    private final AtomicInteger counter = new AtomicInteger(1);

    @Override
    public Thread newThread(Runnable r) {
      Thread t = new Thread(r, "inventory-worker-" + counter.getAndIncrement());
      t.setDaemon(true);
      return t;
    }
  }
}
