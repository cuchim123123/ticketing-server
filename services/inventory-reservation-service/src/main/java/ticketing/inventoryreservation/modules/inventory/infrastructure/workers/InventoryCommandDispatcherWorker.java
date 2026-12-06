package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;

/**
 * SQS FIFO command queue consumer routing asynchronous cross-service commands to dedicated
 * inventory application handlers; never deletes failed messages so retry/DLQ semantics stay intact.
 */
final class InventoryCommandDispatcherWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(InventoryCommandDispatcherWorker.class);

  private final InitializeInventoryHandler initializeInventoryHandler;
  private final ConfigurePolicyHandler configurePolicyHandler;
  private final CommitReservationHandler commitReservationHandler;
  private final FinalizeGuardHandler finalizeGuardHandler;
  private final ReleaseReservationHandler releaseReservationHandler;
  private final RestoreOrRetireHandler restoreOrRetireHandler;
  private final ExecuteEscrowTransferHandler executeEscrowTransferHandler;
  private final RecoverLaneHandler recoverLaneHandler;
  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final ObjectMapper objectMapper;
  private final InventoryCommandPayloadMapper payloadMapper;
  private final InventoryBarrierCoordinator barrierCoordinator;
  private final InventoryCommandBatchGuard batchGuard;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String campaignRepliesQueueName;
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
    this.initializeInventoryHandler = Objects.requireNonNull(initializeInventoryHandler);
    this.configurePolicyHandler = Objects.requireNonNull(configurePolicyHandler);
    this.commitReservationHandler = Objects.requireNonNull(commitReservationHandler);
    this.finalizeGuardHandler = Objects.requireNonNull(finalizeGuardHandler);
    this.releaseReservationHandler = Objects.requireNonNull(releaseReservationHandler);
    this.restoreOrRetireHandler = Objects.requireNonNull(restoreOrRetireHandler);
    this.executeEscrowTransferHandler = Objects.requireNonNull(executeEscrowTransferHandler);
    this.recoverLaneHandler = Objects.requireNonNull(recoverLaneHandler);
    this.laneEngine = Objects.requireNonNull(laneEngine);
    this.journalStore = Objects.requireNonNull(journalStore);
    this.ownership = Objects.requireNonNull(ownership);
    this.sqsSupport = Objects.requireNonNull(sqsSupport);
    this.objectMapper = Objects.requireNonNull(objectMapper).copy();
    this.payloadMapper = new InventoryCommandPayloadMapper(Objects.requireNonNull(clock));
    this.barrierCoordinator =
        new InventoryBarrierCoordinator(
            configurePolicyHandler,
            laneEngine,
            journalStore,
            ownership,
            sqsSupport,
            this.objectMapper,
            clock,
            bookingCommandsQueueName,
            catalogRepliesQueueName,
            drainPersistenceAction);
    this.batchGuard = new InventoryCommandBatchGuard(journalStore, sqsSupport, clock);
    this.commandsQueueName = Objects.requireNonNull(commandsQueueName);
    this.catalogRepliesQueueName = Objects.requireNonNull(catalogRepliesQueueName);
    this.campaignRepliesQueueName = Objects.requireNonNull(campaignRepliesQueueName);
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
      if (!dispatchCommand(type, opId, payload)) {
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

  private boolean dispatchCommand(String type, String opId, JsonNode payload)
      throws JsonProcessingException {
    switch (type) {
      case "InitializeInventory", "PerformancePublicationRequested" -> {
        handleInitialize(opId, payload);
        return true;
      }
      case "ActivateCampaignOffers",
          "CampaignActivationRequested",
          "PrepareCampaignAllocation",
          "AdjustCampaignAllocation" -> {
        handleCampaignOfferCommand(opId, type, payload);
        return true;
      }
      case "PreparePerformancePolicyRevision" -> {
        barrierCoordinator.handlePerformancePolicyRevision(opId, payload);
        return true;
      }
      case "CloseCampaign", "CloseCampaignAllocation" -> {
        handleCloseCampaign(opId, payload);
        return true;
      }
      case "CommitReservation" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        commitReservationHandler.execute(
            new CommitReservationCommand(
                "commit:" + opId, perfId, resolveLaneId(payload, perfId, resId), resId));
        return true;
      }
      case "FinalizeReservationGuard" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        finalizeGuardHandler.execute(
            new FinalizeGuardCommand(
                "finalize-guard:" + opId,
                perfId,
                resolveLaneId(payload, perfId, resId),
                resolveCustomerId(payload, resId),
                resId));
        return true;
      }
      case "ReleaseReservation" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        releaseReservationHandler.execute(
            new ReleaseReservationCommand(
                "release:" + opId,
                perfId,
                resolveLaneId(payload, perfId, resId),
                resId,
                payload.path("releaseAuthorizationId").asText(),
                payload.path("stillSellable").asBoolean(true)));
        return true;
      }
      case "RestoreOrRetire", "RestoreOrRetireInventory" -> {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        UUID resId = UUID.fromString(payload.path("reservationId").asText());
        boolean eligibleForResale = payload.path("eligibleForResale").asBoolean(false);
        int laneId = resolveLaneId(payload, perfId, resId);
        LaneKey laneKey = new LaneKey(perfId, laneId);
        if (!eligibleForResale
            && journalStore
                .findLeaseFresh(laneKey)
                .map(l -> l.state() == LaneLifecycleState.FENCING)
                .orElse(false)) {
          LOGGER.info(
              "Skipping post-cancellation retire for already-fenced lane {} reservation {}",
              laneKey.fifoGroupId(),
              resId);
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

  private void handleInitialize(String opId, JsonNode payload) throws JsonProcessingException {
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    int lanes = payload.path("laneCount").asInt(4);
    Map<UUID, Integer> capByCat = new LinkedHashMap<>();
    JsonNode cats = payload.path("configuredCapacityByCategory");
    if (cats.isObject()) {
      cats.properties()
          .forEach(e -> capByCat.put(UUID.fromString(e.getKey()), e.getValue().asInt()));
    }
    if (capByCat.isEmpty()) {
      throw new IllegalArgumentException(
          "InitializeInventory missing configuredCapacityByCategory for " + perfId);
    }
    initializeInventoryHandler.execute(
        new InitializeInventoryCommand(opId, perfId, lanes, capByCat));
    sqsSupport.sendFifoOrThrow(
        catalogRepliesQueueName,
        perfId.toString(),
        "pub-ack-" + perfId + "-" + opId,
        sqsSupport.buildReplyJson(
            "PublicationAck", perfId.toString(), "INVENTORY", opId, List.of()));
  }

  private void handleCloseCampaign(String opId, JsonNode payload) {
    UUID campId = UUID.fromString(payload.path("campaignId").asText());
    if (payload.has("performanceIds") && payload.get("performanceIds").isArray()) {
      int idx = 0;
      for (JsonNode p : payload.get("performanceIds")) {
        configurePolicyHandler.execute(
            new ConfigurePolicyCommand(
                opId + "-" + idx++,
                "CLOSE_CAMPAIGN",
                UUID.fromString(p.asText()),
                campId,
                null,
                null,
                null));
      }
    } else if (payload.hasNonNull("performanceId")) {
      configurePolicyHandler.execute(
          new ConfigurePolicyCommand(
              opId,
              "CLOSE_CAMPAIGN",
              UUID.fromString(payload.get("performanceId").asText()),
              campId,
              null,
              null,
              null));
    }
  }

  private void handleCampaignOfferCommand(String opId, String type, JsonNode payload)
      throws JsonProcessingException {
    UUID fallbackPerfId =
        payload.hasNonNull("performanceId")
            ? UUID.fromString(payload.get("performanceId").asText())
            : null;
    UUID campId = UUID.fromString(payload.path("campaignId").asText());
    long revision = payload.path("revision").asLong(0L);
    JsonNode offers = payload.path("offers");
    if (offers.isArray()) {
      int idx = 0;
      for (JsonNode o : offers) {
        UUID perfId =
            o.hasNonNull("performanceId")
                ? UUID.fromString(o.get("performanceId").asText())
                : fallbackPerfId;
        if (perfId == null) {
          continue;
        }
        OfferPolicy policy = payloadMapper.parseOfferPolicy(o, campId, perfId);
        Integer cap = policy.quantityCap();
        Integer requestedAlloc =
            o.hasNonNull("requestedAllocationQuantity")
                ? Integer.valueOf(o.get("requestedAllocationQuantity").asInt())
                : cap;
        if (policy.sourceType() == InventorySourceType.DEDICATED
            && requestedAlloc != null
            && requestedAlloc > 0) {
          configurePolicyHandler.execute(
              new ConfigurePolicyCommand(
                  opId + "-prep-" + idx,
                  "PREPARE_ALLOCATION",
                  perfId,
                  campId,
                  policy,
                  requestedAlloc,
                  cap));
        }
        configurePolicyHandler.execute(
            new ConfigurePolicyCommand(
                opId + "-act-" + idx, "ACTIVATE_POLICY", perfId, campId, policy, null, cap));
        idx++;
      }
    }
    if (!"AdjustCampaignAllocation".equals(type)) {
      sqsSupport.sendFifoOrThrow(
          campaignRepliesQueueName,
          campId.toString(),
          "camp-ack-" + campId + "-" + opId,
          sqsSupport.buildCampaignReplyJson(
              "CampaignActivationAck", campId.toString(), "INVENTORY", opId, revision));
    }
  }

  private int resolveLaneId(JsonNode payload, UUID perfId, UUID resId) {
    if (payload.hasNonNull("laneId")) {
      return payload.get("laneId").asInt();
    }
    var journaled = journalStore.findJournaledReservation(resId);
    if (journaled.isPresent()) {
      return journaled.get().laneId();
    }
    int lanes = laneEngine.configuredLaneCount(perfId);
    for (int l = 0; l < lanes; l++) {
      if (laneEngine.findReservation(new LaneKey(perfId, l), resId).isPresent()) {
        return l;
      }
    }
    throw new IllegalStateException(
        "Unable to resolve laneId for reservation " + resId + " on performance " + perfId);
  }

  private UUID resolveCustomerId(JsonNode payload, UUID resId) {
    if (payload.hasNonNull("customerId")) {
      return UUID.fromString(payload.get("customerId").asText());
    }
    return journalStore
        .findJournaledReservation(resId)
        .map(ReservationSnapshot::customerId)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Unable to resolve customerId for FinalizeReservationGuard resId=" + resId));
  }
}
