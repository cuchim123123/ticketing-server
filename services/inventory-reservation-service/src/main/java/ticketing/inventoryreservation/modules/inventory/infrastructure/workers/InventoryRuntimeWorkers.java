package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.restoreorretire.RestoreOrRetireHandler;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.AwsDynamoDbInventoryJournalStore;

/**
 * Bounded production background workers for inventory-reservation-service:
 *
 * <ol>
 *   <li>SQS FIFO persistence handoff consumer ({@code inventory-persistence.fifo} -> DynamoDB
 *       journal/outbox/poison staging).
 *   <li>DynamoDB outbox relay ({@code inventory_outbox} -> Kafka {@code
 *       ticketing.inventory.events.v1} + targeted {@code booking-commands.fifo}).
 *   <li>SQS FIFO command consumer ({@code inventory-commands.fifo} -> catalog publish/cancel,
 *       campaign activate/close, booking commit/release/restore -> replies).
 * </ol>
 */
public final class InventoryRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryRuntimeWorkers.class);

  private final boolean enabled;
  private final ProcessHandoffHandler processHandoffHandler;
  private final InitializeInventoryHandler initializeInventoryHandler;
  private final ConfigurePolicyHandler configurePolicyHandler;
  private final CommitReservationHandler commitReservationHandler;
  private final FinalizeGuardHandler finalizeGuardHandler;
  private final ReleaseReservationHandler releaseReservationHandler;
  private final RestoreOrRetireHandler restoreOrRetireHandler;
  private final InventoryLaneEnginePort laneEngine;
  private final AwsDynamoDbInventoryJournalStore dynamoJournalStore;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final String commandsQueueName;
  private final String bookingCommandsQueueName;
  private final String catalogRepliesQueueName;
  private final String campaignRepliesQueueName;
  private final String eventsTopic;
  private final String ownerInstanceId;
  private final int leaseSeconds;
  private final ScheduledExecutorService executor;

  public InventoryRuntimeWorkers(
      boolean enabled,
      ProcessHandoffHandler processHandoffHandler,
      InitializeInventoryHandler initializeInventoryHandler,
      ConfigurePolicyHandler configurePolicyHandler,
      CommitReservationHandler commitReservationHandler,
      FinalizeGuardHandler finalizeGuardHandler,
      ReleaseReservationHandler releaseReservationHandler,
      RestoreOrRetireHandler restoreOrRetireHandler,
      InventoryLaneEnginePort laneEngine,
      AwsDynamoDbInventoryJournalStore dynamoJournalStore,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      String commandsQueueName,
      String bookingCommandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      String eventsTopic,
      String ownerInstanceId,
      int leaseSeconds) {
    this.enabled = enabled;
    this.processHandoffHandler =
        Objects.requireNonNull(processHandoffHandler, "processHandoffHandler required");
    this.initializeInventoryHandler =
        Objects.requireNonNull(initializeInventoryHandler, "initializeInventoryHandler required");
    this.configurePolicyHandler =
        Objects.requireNonNull(configurePolicyHandler, "configurePolicyHandler required");
    this.commitReservationHandler =
        Objects.requireNonNull(commitReservationHandler, "commitReservationHandler required");
    this.finalizeGuardHandler =
        Objects.requireNonNull(finalizeGuardHandler, "finalizeGuardHandler required");
    this.releaseReservationHandler =
        Objects.requireNonNull(releaseReservationHandler, "releaseReservationHandler required");
    this.restoreOrRetireHandler =
        Objects.requireNonNull(restoreOrRetireHandler, "restoreOrRetireHandler required");
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.dynamoJournalStore =
        Objects.requireNonNull(dynamoJournalStore, "dynamoJournalStore required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.bookingCommandsQueueName =
        Objects.requireNonNull(bookingCommandsQueueName, "bookingCommandsQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.campaignRepliesQueueName =
        Objects.requireNonNull(campaignRepliesQueueName, "campaignRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
    this.ownerInstanceId = Objects.requireNonNull(ownerInstanceId, "ownerInstanceId required");
    this.leaseSeconds = Math.max(30, leaseSeconds);
    this.executor = Executors.newScheduledThreadPool(4);
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::runPersistenceStep, 100, 50, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runOutboxRelayStep, 150, 50, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runCommandsConsumerStep, 200, 150, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runLeaseHeartbeatStep, 30, 30, TimeUnit.SECONDS);
    LOGGER.info(
        "InventoryRuntimeWorkers started (persistence, outbox->Kafka/SQS, commands, lease-heartbeat)");
  }

  public void runLeaseHeartbeatStep() {
    try {
      dynamoJournalStore.renewOwnedActiveLeases(ownerInstanceId, Instant.now(), leaseSeconds);
    } catch (RuntimeException ex) {
      LOGGER.warn("Lease heartbeat renewal cycle error: {}", ex.getMessage());
    }
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void runPersistenceStep() {
    try {
      for (int round = 0; round < 20; round++) {
        var res = processHandoffHandler.handle(new ProcessHandoffCommand(10));
        int total =
            res.appliedBatches()
                + res.duplicateBatches()
                + res.sealsProcessed()
                + res.poisonStaged();
        if (total == 0) {
          break;
        }
      }
    } catch (RuntimeException ex) {
      LOGGER.warn("Persistence handoff worker cycle error: {}", ex.getMessage());
    }
  }

  public void runOutboxRelayStep() {
    try {
      for (int round = 0; round < 10; round++) {
        List<OutboxEventRecord> unpublished = dynamoJournalStore.listUnpublishedOutboxEvents(50);
        if (unpublished.isEmpty()) {
          break;
        }
        for (OutboxEventRecord rec : unpublished) {
          String envelopeJson = objectMapper.writeValueAsString(rec);
          kafkaTemplate.send(eventsTopic, rec.partitionKey(), envelopeJson);

          if ("ReservationAccepted".equals(rec.eventType())) {
            String matPayload = enrichMaterializePayload(rec.payloadJson());
            sendFifo(
                bookingCommandsQueueName,
                rec.aggregateId().toString(),
                "mat-" + rec.eventId(),
                buildCommandJson("MaterializeBooking", matPayload, rec.eventId().toString()));
          }
          dynamoJournalStore.markOutboxPublished(rec);
        }
      }
    } catch (JsonProcessingException | RuntimeException ex) {
      LOGGER.warn("DynamoDB outbox relay error: {}", ex.getMessage());
    }
  }

  public void runCommandsConsumerStep() {
    try {
      String qUrl = queueUrl(commandsQueueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .maxNumberOfMessages(5)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleCommandMessage(msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (RuntimeException ex) {
      LOGGER.warn("Inventory commands consumer cycle error: {}", ex.getMessage());
    }
  }

  private boolean handleCommandMessage(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String opId = root.path("operationId").asText(UUID.randomUUID().toString());

      switch (type) {
        case "InitializeInventory", "PerformancePublicationRequested" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          int lanes = payload.path("laneCount").asInt(4);
          Map<UUID, Integer> capByCat = new LinkedHashMap<>();
          JsonNode cats = payload.path("configuredCapacityByCategory");
          if (cats.isObject()) {
            cats.properties()
                .forEach(e -> capByCat.put(UUID.fromString(e.getKey()), e.getValue().asInt()));
          }
          if (!capByCat.isEmpty()) {
            initializeInventoryHandler.handle(
                new InitializeInventoryCommand(opId, perfId, lanes, capByCat));
          }
          sendFifo(
              catalogRepliesQueueName,
              perfId.toString(),
              "pub-ack-" + perfId + "-" + opId,
              buildReplyJson("PublicationAck", perfId.toString(), "INVENTORY", opId, List.of()));
          return true;
        }
        case "ActivateCampaignOffers",
            "CampaignActivationRequested",
            "PrepareCampaignAllocation" -> {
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
              UUID offerId = UUID.fromString(o.path("offerId").asText());
              UUID catId = UUID.fromString(o.path("categoryId").asText());
              InventorySourceType src =
                  InventorySourceType.valueOf(o.path("sourceType").asText("GENERAL"));
              Integer cap =
                  o.hasNonNull("quantityCap")
                      ? Integer.valueOf(o.get("quantityCap").asInt())
                      : null;
              Integer requestedAlloc =
                  o.hasNonNull("requestedAllocationQuantity")
                      ? Integer.valueOf(o.get("requestedAllocationQuantity").asInt())
                      : cap;
              Instant startsAt = Instant.parse(o.path("startsAt").asText(Instant.now().toString()));
              Instant endsAt =
                  Instant.parse(o.path("endsAt").asText(startsAt.plusSeconds(86400).toString()));
              Instant lastSellableAt =
                  o.hasNonNull("lastSellableAt")
                      ? Instant.parse(o.get("lastSellableAt").asText())
                      : endsAt;
              Instant checkInClosesAt =
                  o.hasNonNull("checkInClosesAt")
                      ? Instant.parse(o.get("checkInClosesAt").asText())
                      : endsAt.plusSeconds(7200);
              OfferPolicy policy =
                  new OfferPolicy(
                      offerId,
                      campId,
                      perfId,
                      catId,
                      o.path("offerVersion").asLong(1L),
                      o.path("priceMinorUnits").asLong(100_000L),
                      o.path("currency").asText("VND"),
                      src,
                      cap,
                      startsAt,
                      endsAt,
                      lastSellableAt,
                      checkInClosesAt,
                      o.path("checkoutDurationSeconds").asInt(600),
                      o.path("customerLimit").asInt(4),
                      o.path("requiresPermit").asBoolean(false),
                      true);
              if (src == InventorySourceType.DEDICATED
                  && requestedAlloc != null
                  && requestedAlloc > 0) {
                configurePolicyHandler.handle(
                    new ConfigurePolicyCommand(
                        opId + "-prep-" + idx,
                        "PREPARE_ALLOCATION",
                        perfId,
                        campId,
                        policy,
                        requestedAlloc,
                        cap));
              }
              configurePolicyHandler.handle(
                  new ConfigurePolicyCommand(
                      opId + "-act-" + idx, "ACTIVATE_POLICY", perfId, campId, policy, null, cap));
              idx++;
            }
          }
          sendFifo(
              campaignRepliesQueueName,
              campId.toString(),
              "camp-ack-" + campId + "-" + opId,
              buildCampaignReplyJson(
                  "CampaignActivationAck", campId.toString(), "INVENTORY", opId, revision));
          return true;
        }
        case "CloseCampaign", "CloseCampaignAllocation" -> {
          UUID campId = UUID.fromString(payload.path("campaignId").asText());
          if (payload.has("performanceIds") && payload.get("performanceIds").isArray()) {
            int idx = 0;
            for (JsonNode p : payload.get("performanceIds")) {
              configurePolicyHandler.handle(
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
            UUID perfId = UUID.fromString(payload.get("performanceId").asText());
            configurePolicyHandler.handle(
                new ConfigurePolicyCommand(
                    opId, "CLOSE_CAMPAIGN", perfId, campId, null, null, null));
          }
          return true;
        }
        case "CommitReservation" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID resId = UUID.fromString(payload.path("reservationId").asText());
          int laneId = resolveLaneId(payload, perfId, resId);
          commitReservationHandler.handle(
              new CommitReservationCommand(opId, perfId, laneId, resId));
          return true;
        }
        case "FinalizeReservationGuard" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID resId = UUID.fromString(payload.path("reservationId").asText());
          UUID customerId =
              payload.hasNonNull("customerId")
                  ? UUID.fromString(payload.get("customerId").asText())
                  : resId;
          int laneId = resolveLaneId(payload, perfId, resId);
          finalizeGuardHandler.handle(
              new FinalizeGuardCommand(opId, perfId, laneId, customerId, resId));
          return true;
        }
        case "ReleaseReservation" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID resId = UUID.fromString(payload.path("reservationId").asText());
          int laneId = resolveLaneId(payload, perfId, resId);
          String authId = payload.path("releaseAuthorizationId").asText();
          boolean stillSellable = payload.path("stillSellable").asBoolean(true);
          releaseReservationHandler.handle(
              new ReleaseReservationCommand(opId, perfId, laneId, resId, authId, stillSellable));
          return true;
        }
        case "RestoreOrRetire", "RestoreOrRetireInventory" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID resId = UUID.fromString(payload.path("reservationId").asText());
          int laneId = resolveLaneId(payload, perfId, resId);
          boolean eligible = payload.path("eligibleForResale").asBoolean(false);
          restoreOrRetireHandler.handle(
              new RestoreOrRetireCommand(opId, perfId, laneId, resId, eligible));
          return true;
        }
        case "PerformanceCancellationBarrier", "FreezeAndEnumeratePerformance" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          int lanes = laneEngine.configuredLaneCount(perfId);
          for (int l = 0; l < lanes; l++) {
            LaneKey lk = new LaneKey(perfId, l);
            dynamoJournalStore
                .findLease(lk)
                .ifPresent(lease -> laneEngine.fenceLane(lk, lease.epoch(), Instant.now()));
          }
          List<ReservationSnapshot> sealed =
              dynamoJournalStore.enumeratePerformanceReservations(perfId);
          List<String> reservationIds =
              sealed.stream().map(r -> r.reservationId().toString()).toList();
          sendFifo(
              catalogRepliesQueueName,
              perfId.toString(),
              "cancel-ack-inv-" + perfId,
              buildReplyJson(
                  "CancellationBarrierAck", perfId.toString(), "INVENTORY", opId, reservationIds));
          for (ReservationSnapshot res : sealed) {
            sendFifo(
                bookingCommandsQueueName,
                res.reservationId().toString(),
                "org-cancel-" + perfId + "-" + res.reservationId(),
                buildCommandJson(
                    "HandleOrganizerCancellation", objectMapper.writeValueAsString(res), opId));
          }
          return true;
        }
        default -> {
          LOGGER.warn("Ignoring unknown inventory SQS commandType={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | RuntimeException ex) {
      LOGGER.error("Failed handling inventory SQS command: {}", ex.getMessage());
      return true;
    }
  }

  private String enrichMaterializePayload(String snapshotJson) throws JsonProcessingException {
    JsonNode node = objectMapper.readTree(snapshotJson);
    Map<String, Object> flat = new LinkedHashMap<>();
    node.properties().forEach(e -> flat.put(e.getKey(), e.getValue()));
    JsonNode lines = node.path("lines");
    if (lines.isArray() && !lines.isEmpty()) {
      JsonNode first = lines.get(0);
      flat.putIfAbsent("offerId", first.path("offerId").asText());
      flat.putIfAbsent("categoryId", first.path("categoryId").asText());
      flat.putIfAbsent("quantity", first.path("quantity").asInt(1));
      flat.putIfAbsent("unitPriceMinor", first.path("unitPriceMinorUnits").asLong(100_000L));
      flat.putIfAbsent("currency", first.path("currency").asText("VND"));
    }
    return objectMapper.writeValueAsString(flat);
  }

  private void sendFifo(String queueName, String groupId, String dedupeId, String body) {
    try {
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl(queueName))
              .messageGroupId(groupId)
              .messageDeduplicationId(dedupeId)
              .messageBody(body)
              .build());
    } catch (SdkException ex) {
      LOGGER.warn("Failed sending SQS FIFO to {}: {}", queueName, ex.getMessage());
    }
  }

  private String queueUrl(String queueName) {
    return sqsClient
        .getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build())
        .queueUrl();
  }

  private String buildCommandJson(String commandType, String payloadJson, String operationId)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("commandType", commandType);
    map.put("operationId", operationId);
    map.put("payload", objectMapper.readTree(payloadJson));
    return objectMapper.writeValueAsString(map);
  }

  private int resolveLaneId(JsonNode payload, UUID perfId, UUID resId) {
    if (payload.hasNonNull("laneId")) {
      return payload.get("laneId").asInt();
    }
    int lanes = laneEngine.configuredLaneCount(perfId);
    for (int l = 0; l < lanes; l++) {
      if (laneEngine.findReservation(new LaneKey(perfId, l), resId).isPresent()) {
        return l;
      }
    }
    return dynamoJournalStore.enumeratePerformanceReservations(perfId).stream()
        .filter(r -> r.reservationId().equals(resId))
        .map(ReservationSnapshot::laneId)
        .findFirst()
        .orElse(0);
  }

  private String buildCampaignReplyJson(
      String replyType, String aggregateId, String participant, String operationId, long revision)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("replyType", replyType);
    map.put("aggregateId", aggregateId);
    map.put("participant", participant);
    map.put("operationId", operationId);
    map.put("revision", revision);
    return objectMapper.writeValueAsString(map);
  }

  private String buildReplyJson(
      String replyType,
      String aggregateId,
      String participant,
      String operationId,
      List<String> sealedReservationIds)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("replyType", replyType);
    map.put("aggregateId", aggregateId);
    map.put("participant", participant);
    map.put("operationId", operationId);
    map.put("sealedReservationIds", sealedReservationIds);
    return objectMapper.writeValueAsString(map);
  }
}
