package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.DurableMutationPublisherPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * SQS FIFO command queue consumer routing asynchronous cross-service commands to dedicated
 * inventory application handlers; never deletes failed messages so retry/DLQ semantics stay intact.
 */
final class InventoryCommandDispatcherWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(InventoryCommandDispatcherWorker.class);

  private final CommitReservationHandler commitReservationHandler;
  private final FinalizeGuardHandler finalizeGuardHandler;
  private final ReleaseReservationHandler releaseReservationHandler;
  private final RestoreOrRetireHandler restoreOrRetireHandler;
  private final ExecuteEscrowTransferHandler executeEscrowTransferHandler;
  private final RecoverLaneHandler recoverLaneHandler;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final ObjectMapper objectMapper;
  private final InventoryLifecycleCommandCoordinator lifecycleCoordinator;
  private final InventoryCommandPeerRouter peerRouter;
  private final InventoryBarrierCoordinator barrierCoordinator;
  private final InventoryCommandBatchGuard batchGuard;
  private final String commandsQueueName;
  private final int leaseSeconds;

  InventoryCommandDispatcherWorker(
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
      SqsQueueEnvelopeSupport sqsSupport,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      int leaseSeconds,
      Runnable drainPersistenceAction) {
    this(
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
        null,
        null,
        null,
        null,
        sqsSupport,
        objectMapper,
        clock,
        commandsQueueName,
        bookingCommandsQueueName,
        catalogRepliesQueueName,
        campaignRepliesQueueName,
        leaseSeconds,
        drainPersistenceAction);
  }

  InventoryCommandDispatcherWorker(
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
      DurableMutationPublisherPort publisher,
      FifoHandoffQueuePort fifoQueue,
      InventoryIdGenerator idGenerator,
      PeerLaneGatewayPort peerGateway,
      SqsQueueEnvelopeSupport sqsSupport,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      int leaseSeconds,
      Runnable drainPersistenceAction) {
    this.commitReservationHandler = Objects.requireNonNull(commitReservationHandler);
    this.finalizeGuardHandler = Objects.requireNonNull(finalizeGuardHandler);
    this.releaseReservationHandler = Objects.requireNonNull(releaseReservationHandler);
    this.restoreOrRetireHandler = Objects.requireNonNull(restoreOrRetireHandler);
    this.executeEscrowTransferHandler = Objects.requireNonNull(executeEscrowTransferHandler);
    this.recoverLaneHandler = Objects.requireNonNull(recoverLaneHandler);
    this.journalStore = Objects.requireNonNull(journalStore);
    this.ownership = Objects.requireNonNull(ownership);
    this.sqsSupport = Objects.requireNonNull(sqsSupport);
    this.objectMapper = Objects.requireNonNull(objectMapper).copy();
    Clock nonNullClock = Objects.requireNonNull(clock);
    this.lifecycleCoordinator =
        new InventoryLifecycleCommandCoordinator(
            initializeInventoryHandler,
            configurePolicyHandler,
            journalStore,
            sqsSupport,
            new InventoryCommandPayloadMapper(),
            catalogRepliesQueueName,
            campaignRepliesQueueName);
    this.peerRouter =
        new InventoryCommandPeerRouter(
            laneEngine, journalStore, ownership, peerGateway, nonNullClock);
    this.barrierCoordinator =
        new InventoryBarrierCoordinator(
            configurePolicyHandler,
            laneEngine,
            journalStore,
            ownership,
            publisher,
            fifoQueue,
            idGenerator,
            sqsSupport,
            this.objectMapper,
            nonNullClock,
            bookingCommandsQueueName,
            catalogRepliesQueueName,
            drainPersistenceAction);
    this.batchGuard = new InventoryCommandBatchGuard(journalStore, sqsSupport, nonNullClock);
    this.commandsQueueName = Objects.requireNonNull(commandsQueueName);
    this.leaseSeconds = leaseSeconds;
  }

  void runCommandsStep() {
    runQueueStep(commandsQueueName);
  }

  void runQueueStep(String queueName) {
    try {
      List<Message> messages = sqsSupport.receiveMessages(queueName, 10, 1);
      if (messages.isEmpty()) {
        return;
      }
      batchGuard.processBatch(queueName, messages, this::dispatchWithDisposition);
    } catch (Throwable ex) {
      LOGGER.warn("Inventory SQS consumer cycle error queue={}: {}", queueName, ex.getMessage());
    }
  }

  boolean handleCommandMessage(String body) {
    return dispatchWithDisposition(body).disposition()
        == InventoryCommandBatchGuard.CommandDisposition.SUCCEEDED;
  }

  InventoryCommandBatchGuard.DispatchOutcome dispatchWithDisposition(String body) {
    JsonNode root;
    try {
      root = objectMapper.readTree(body);
    } catch (JsonProcessingException ex) {
      LOGGER.error("Unparseable inventory command JSON: {}", ex.getMessage());
      return InventoryCommandBatchGuard.DispatchOutcome.permanentPoison(
          "MALFORMED", ex.getMessage());
    }

    String type = root.path("commandType").asText(root.path("eventType").asText(""));
    try {
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String opId = root.path("operationId").asText("");
      if (opId.isBlank()) {
        opId = "cmd-" + UUID.nameUUIDFromBytes(body.getBytes(StandardCharsets.UTF_8));
      }
      if (!dispatchCommand(type, opId, payload, body)) {
        return InventoryCommandBatchGuard.DispatchOutcome.permanentPoison(
            type, "Unknown inventory commandType=" + type);
      }
      return InventoryCommandBatchGuard.DispatchOutcome.succeeded(type);
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.error("Permanent invalid inventory SQS command type={}: {}", type, ex.getMessage());
      return InventoryCommandBatchGuard.DispatchOutcome.permanentPoison(type, ex.getMessage());
    } catch (RuntimeException ex) {
      LOGGER.error("Transient inventory SQS command failure type={}: {}", type, ex.getMessage());
      return InventoryCommandBatchGuard.DispatchOutcome.transientFailure(type, ex.getMessage());
    }
  }

  private boolean dispatchCommand(String type, String opId, JsonNode payload, String rawBody)
      throws JsonProcessingException {
    switch (type) {
      case "InitializeInventory", "PerformancePublicationRequested" -> {
        lifecycleCoordinator.handleInitialize(opId, payload);
        return true;
      }
      case "ActivateCampaignOffers",
          "CampaignActivationRequested",
          "PrepareCampaignAllocation",
          "AdjustCampaignAllocation" -> {
        lifecycleCoordinator.handleCampaignOfferCommand(opId, type, payload);
        return true;
      }
      case "PreparePerformancePolicyRevision" -> {
        barrierCoordinator.handlePerformancePolicyRevision(opId, payload);
        return true;
      }
      case "CloseCampaign", "CloseCampaignAllocation" -> {
        lifecycleCoordinator.handleCloseCampaign(opId, payload);
        return true;
      }
      case "CommitReservation" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        int laneId = peerRouter.resolveLaneId(payload, perfId, resId);
        if (peerRouter.forwardIfOwnedByPeer(new LaneKey(perfId, laneId), rawBody)) {
          return true;
        }
        commitReservationHandler.execute(
            new CommitReservationCommand("commit:" + opId, perfId, laneId, resId));
        return true;
      }
      case "FinalizeReservationGuard" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        int laneId = peerRouter.resolveLaneId(payload, perfId, resId);
        if (peerRouter.forwardIfOwnedByPeer(new LaneKey(perfId, laneId), rawBody)) {
          return true;
        }
        finalizeGuardHandler.execute(
            new FinalizeGuardCommand(
                "finalize-guard:" + opId,
                perfId,
                laneId,
                peerRouter.resolveCustomerId(payload, resId),
                resId));
        return true;
      }
      case "ReleaseReservation" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        if (!payload.has("stillSellable") || !payload.get("stillSellable").isBoolean()) {
          throw new IllegalArgumentException(
              "ReleaseReservation requires explicit boolean stillSellable (AUD-15)");
        }
        boolean stillSellable = payload.get("stillSellable").asBoolean();
        int laneId = peerRouter.resolveLaneId(payload, perfId, resId);
        if (peerRouter.forwardIfOwnedByPeer(new LaneKey(perfId, laneId), rawBody)) {
          return true;
        }
        releaseReservationHandler.execute(
            new ReleaseReservationCommand(
                "release:" + opId,
                perfId,
                laneId,
                resId,
                payload.path("releaseAuthorizationId").asText(),
                stillSellable));
        return true;
      }
      case "RestoreOrRetire", "RestoreOrRetireInventory" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        if (!payload.has("eligibleForResale") || !payload.get("eligibleForResale").isBoolean()) {
          throw new IllegalArgumentException(
              "RestoreOrRetireInventory requires explicit boolean eligibleForResale (AUD-15)");
        }
        boolean eligibleForResale = payload.get("eligibleForResale").asBoolean();
        int laneId = peerRouter.resolveLaneId(payload, perfId, resId);
        LaneKey laneKey = new LaneKey(perfId, laneId);
        if (!eligibleForResale
            && journalStore
                .findLeaseFresh(laneKey)
                .map(l -> l.state() == LaneLifecycleState.CANCELLED)
                .orElse(false)) {
          LOGGER.info(
              "Skipping post-cancellation retire for permanently CANCELLED lane {} reservation {}",
              laneKey.fifoGroupId(),
              resId);
          return true;
        }
        if (peerRouter.forwardIfOwnedByPeer(laneKey, rawBody)) {
          return true;
        }
        restoreOrRetireHandler.execute(
            new RestoreOrRetireCommand(
                "restore-or-retire:" + opId, perfId, laneId, resId, eligibleForResale));
        return true;
      }
      case "ExecuteEscrowTransfer" -> {
        executeEscrowTransferHandler.execute(
            new ExecuteEscrowTransferCommand(
                UUID.fromString(payload.path("transferId").asText()),
                UUID.fromString(payload.path("performanceId").asText()),
                payload.path("sourceLaneId").asInt(),
                payload.path("destinationLaneId").asInt(),
                UUID.fromString(payload.path("categoryId").asText()),
                payload.hasNonNull("offerId")
                    ? UUID.fromString(payload.get("offerId").asText())
                    : null,
                InventorySourceType.valueOf(payload.path("sourceType").asText("GENERAL")),
                payload.path("quantity").asInt(),
                payload.path("quotaQuantity").asInt(0)));
        return true;
      }
      case "RecoverLane" -> {
        recoverLaneHandler.execute(
            new RecoverLaneCommand(
                UUID.fromString(payload.path("performanceId").asText()),
                payload.path("laneId").asInt(),
                payload.path("newOwnerInstanceId").asText(ownership.ownerInstanceId()),
                payload.path("newLeaseSeconds").asInt(leaseSeconds),
                payload.path("newOwnerEndpoint").asText(ownership.ownerEndpoint())));
        return true;
      }
      case "PerformanceCancellationBarrier", "FreezeAndEnumeratePerformance" -> {
        barrierCoordinator.handleCancellationBarrier(opId, payload);
        return true;
      }
      default -> {
        LOGGER.warn("Unknown inventory SQS commandType={} (leaving for DLQ)", type);
        return false;
      }
    }
  }
}
