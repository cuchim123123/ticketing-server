package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Thin lifecycle coordinator scheduling bounded background inventory workers: persistence handoff,
 * durable outbox relay, incoming SQS command & recovery dispatchers, conditional lease heartbeats,
 * and autonomous expired-lane recovery detection.
 */
public final class InventoryRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryRuntimeWorkers.class);

  private final boolean enabled;
  private final ProcessHandoffHandler processHandoffHandler;
  private final RecoverLaneHandler recoverLaneHandler;
  private final InventoryJournalStorePort journalStore;
  private final InventoryOutboxRelayWorker outboxRelayWorker;
  private final InventoryCommandDispatcherWorker commandDispatcherWorker;
  private final InventoryLaneEnginePort laneEngine;
  private final DurableMutationPublisherPort publisher;
  private final LaneOwnershipPort ownership;
  private final Clock clock;
  private final String recoveryQueueName;
  private final int leaseSeconds;
  private final ScheduledThreadPoolExecutor executor;
  private final AtomicLong totalPoisonStaged = new AtomicLong();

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
      DurableMutationPublisherPort publisher,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      FifoHandoffQueuePort fifoQueue,
      InventoryIdGenerator idGenerator,
      PeerLaneGatewayPort peerGateway,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String recoveryQueueName,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      String eventsTopic,
      int leaseSeconds) {
    this.enabled = enabled;
    this.processHandoffHandler =
        Objects.requireNonNull(processHandoffHandler, "processHandoffHandler required");
    this.recoverLaneHandler =
        Objects.requireNonNull(recoverLaneHandler, "recoverLaneHandler required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.publisher = Objects.requireNonNull(publisher, "publisher required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.recoveryQueueName =
        (recoveryQueueName == null || recoveryQueueName.isBlank())
            ? "inventory-recovery.fifo"
            : recoveryQueueName.trim();
    this.leaseSeconds = Math.max(30, leaseSeconds);

    SqsQueueEnvelopeSupport sqsSupport = new SqsQueueEnvelopeSupport(sqsClient, objectMapper);
    this.outboxRelayWorker =
        new InventoryOutboxRelayWorker(
            journalStore,
            laneEngine,
            ownership,
            kafkaTemplate,
            sqsSupport,
            objectMapper,
            clock,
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
            publisher,
            fifoQueue,
            idGenerator,
            peerGateway,
            sqsSupport,
            objectMapper,
            clock,
            commandsQueueName,
            bookingCommandsQueueName,
            catalogRepliesQueueName,
            campaignRepliesQueueName,
            this.leaseSeconds,
            this::runPersistenceStep);
    this.executor = new ScheduledThreadPoolExecutor(11, new WorkerThreadFactory());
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
    executor.scheduleWithFixedDelay(
        this::runPendingOutboxFlushStep, 200, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runOutboxRelayStep, 150, 50, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runCommandsConsumerStep, 200, 100, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runRecoveryQueueStep, 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runAutonomousRecoveryStep, 5, 5, TimeUnit.SECONDS);
    executor.scheduleWithFixedDelay(
        this::runLeaseHeartbeatStep, heartbeatSec, heartbeatSec, TimeUnit.SECONDS);
    LOGGER.info(
        "InventoryRuntimeWorkers started (owner={}, endpoint={}, heartbeat={}s)",
        ownership.ownerInstanceId(),
        ownership.ownerEndpoint(),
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
      Instant now = clock.instant();
      ownership.renewOwnedActiveLeases(now, leaseSeconds);
      for (LaneLease lease : ownership.locallyOwnedActiveLeases(now)) {
        try {
          var cp = journalStore.getOrInitCheckpoint(lease.laneKey(), lease.epoch(), now);
          publisher.onJournalApplied(lease.laneKey(), cp.epoch(), cp.lastAppliedSeq());
        } catch (RuntimeException laneEx) {
          LOGGER.debug(
              "Deferred durable journal lag sync on {}: {}",
              lease.laneKey().fifoGroupId(),
              laneEx.getMessage());
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Lease heartbeat renewal cycle error: {}", ex.getMessage());
    }
  }

  public void runAutonomousRecoveryStep() {
    try {
      Instant now = clock.instant();
      for (LaneLease lease : journalStore.listAllLeases()) {
        if (lease.state() == LaneLifecycleState.QUARANTINED
            || lease.state() == LaneLifecycleState.CANCELLED) {
          continue;
        }
        Instant safeTakeoverAt = lease.leaseNotAfter().plus(ownership.clockSkewMargin());
        if (!now.isBefore(safeTakeoverAt)) {
          try {
            var res =
                recoverLaneHandler.execute(
                    new RecoverLaneCommand(
                        lease.laneKey().performanceId(),
                        lease.laneKey().laneId(),
                        ownership.ownerInstanceId(),
                        leaseSeconds,
                        ownership.ownerEndpoint()));
            LOGGER.info(
                "Autonomous lane recovery completed lane={} oldEpoch={} newEpoch={} state={}",
                lease.laneKey().fifoGroupId(),
                res.oldEpoch(),
                res.newEpoch(),
                res.finalState());
          } catch (RuntimeException laneEx) {
            LOGGER.debug(
                "Autonomous lane recovery deferred on {}: {}",
                lease.laneKey().fifoGroupId(),
                laneEx.getMessage());
          }
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Autonomous recovery monitor cycle error: {}", ex.getMessage());
    }
  }

  public long totalPoisonStagedCount() {
    return totalPoisonStaged.get();
  }

  public void runPersistenceStep() {
    try {
      for (int round = 0; round < 20; round++) {
        var res = processHandoffHandler.execute(new ProcessHandoffCommand(10));
        if (res.poisonStaged() > 0) {
          totalPoisonStaged.addAndGet(res.poisonStaged());
        }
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

  public int runPendingOutboxFlushStep() {
    int flushed = 0;
    try {
      Instant now = clock.instant();
      for (LaneLease lease : ownership.locallyOwnedActiveLeases(now)) {
        try {
          if (laneEngine.pendingOutboxCount(lease.laneKey()) > 0L) {
            flushed += publisher.flushPending(lease.laneKey(), lease, now);
          }
        } catch (RuntimeException laneEx) {
          LOGGER.debug(
              "Deferred pending outbox flush on {}: {}",
              lease.laneKey().fifoGroupId(),
              laneEx.getMessage());
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Pending outbox flusher cycle error: {}", ex.getMessage());
    }
    return flushed;
  }

  public void runOutboxRelayStep() {
    outboxRelayWorker.runRelayStep();
  }

  public void runCommandsConsumerStep() {
    commandDispatcherWorker.runCommandsStep();
  }

  public void runRecoveryQueueStep() {
    commandDispatcherWorker.runQueueStep(recoveryQueueName);
  }

  public boolean dispatchPeerCommand(String rawBody) {
    return commandDispatcherWorker.handleCommandMessage(rawBody);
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
