package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.PerformanceCutoffRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;

/**
 * Coordinates performance initialization, campaign offer activation/allocation adjustments, and
 * campaign closure SQS commands for {@link InventoryCommandDispatcherWorker}.
 */
final class InventoryLifecycleCommandCoordinator {
  private final InitializeInventoryHandler initializeInventoryHandler;
  private final ConfigurePolicyHandler configurePolicyHandler;
  private final InventoryJournalStorePort journalStore;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final InventoryCommandPayloadMapper payloadMapper;
  private final String catalogRepliesQueueName;
  private final String campaignRepliesQueueName;

  InventoryLifecycleCommandCoordinator(
      InitializeInventoryHandler initializeInventoryHandler,
      ConfigurePolicyHandler configurePolicyHandler,
      InventoryJournalStorePort journalStore,
      SqsQueueEnvelopeSupport sqsSupport,
      InventoryCommandPayloadMapper payloadMapper,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName) {
    this.initializeInventoryHandler = Objects.requireNonNull(initializeInventoryHandler);
    this.configurePolicyHandler = Objects.requireNonNull(configurePolicyHandler);
    this.journalStore = Objects.requireNonNull(journalStore);
    this.sqsSupport = Objects.requireNonNull(sqsSupport);
    this.payloadMapper = Objects.requireNonNull(payloadMapper);
    this.catalogRepliesQueueName = Objects.requireNonNull(catalogRepliesQueueName);
    this.campaignRepliesQueueName = Objects.requireNonNull(campaignRepliesQueueName);
  }

  void handleInitialize(String opId, JsonNode payload) throws JsonProcessingException {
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
    if (payload.hasNonNull("lastSellableAt") && payload.hasNonNull("checkInClosesAt")) {
      journalStore.savePerformanceCutoffs(
          new PerformanceCutoffRecord(
              perfId,
              Instant.parse(payload.get("lastSellableAt").asText()),
              Instant.parse(payload.get("checkInClosesAt").asText())));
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

  void handleCloseCampaign(String opId, JsonNode payload) {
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

  void handleCampaignOfferCommand(String opId, String type, JsonNode payload)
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
        OfferPolicy policy =
            payloadMapper.parseOfferPolicy(
                o, payload, campId, perfId, journalStore.findPerformanceCutoffs(perfId));
        Integer cap = policy.quantityCap();
        Integer requestedAlloc =
            o.hasNonNull("requestedAllocationQuantity")
                ? Integer.valueOf(o.get("requestedAllocationQuantity").asInt())
                : cap;
        if (policy.sourceType() == InventorySourceType.DEDICATED
            && requestedAlloc != null
            && requestedAlloc >= 0) {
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
        Integer laneAllocTotal =
            policy.sourceType() == InventorySourceType.DEDICATED ? requestedAlloc : null;
        configurePolicyHandler.execute(
            new ConfigurePolicyCommand(
                opId + "-act-" + idx,
                "ACTIVATE_POLICY",
                perfId,
                campId,
                policy,
                laneAllocTotal,
                cap));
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
}
