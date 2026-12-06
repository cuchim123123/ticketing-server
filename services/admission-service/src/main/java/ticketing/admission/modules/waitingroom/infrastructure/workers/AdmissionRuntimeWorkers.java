package ticketing.admission.modules.waitingroom.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsCommand;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortCommand;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsCommand;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.UuidAdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.AdmissionInboxJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SchedulerLeaseJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataSchedulerLeaseRepository;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

/**
 * Production runtime workers for {@code admission-service}:
 *
 * <ul>
 *   <li>SQS FIFO command consumer ({@code PrepareWaitingRoom}, {@code CloseWaitingRoom}, {@code
 *       PerformanceCancellationBarrier}) with deterministic inbox deduplication and non-deletion on
 *       transient failure.
 *   <li>DB-leased ({@code scheduler_leases}) cohort freeze scheduler invoking {@link
 *       FreezeCohortHandler} at cutoff.
 *   <li>DB-leased AIMD grant issuance scheduler invoking {@link IssueGrantsHandler} per active
 *       room.
 *   <li>DB-leased grant expiry sweeper invoking {@link ExpireGrantsHandler}.
 * </ul>
 */
public final class AdmissionRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(AdmissionRuntimeWorkers.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration LEASE_DURATION = Duration.ofSeconds(10);
  private static final String LEASE_FREEZE = "admission-cohort-freeze";
  private static final String LEASE_ISSUE = "admission-grant-issuer";
  private static final String LEASE_EXPIRE = "admission-grant-expiry";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final String holderId;
  private final OpenWaitingRoomHandler openWaitingRoomHandler;
  private final FreezeCohortHandler freezeCohortHandler;
  private final IssueGrantsHandler issueGrantsHandler;
  private final CloseWaitingRoomHandler closeWaitingRoomHandler;
  private final ExpireGrantsHandler expireGrantsHandler;
  private final WaitingRoomRepository waitingRoomRepository;
  private final SpringDataSchedulerLeaseRepository leaseRepository;
  private final SpringDataAdmissionInboxRepository inboxRepository;
  private final TransactionRunner transactions;
  private final RedisAdmissionAcceleratedReadPort redisReadPort;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String campaignRepliesQueueName;
  private final String eventsTopic;
  private final ConcurrentHashMap<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor;

  public AdmissionRuntimeWorkers(
      boolean enabled,
      boolean kafkaRelayEnabled,
      String holderId,
      OpenWaitingRoomHandler openWaitingRoomHandler,
      FreezeCohortHandler freezeCohortHandler,
      IssueGrantsHandler issueGrantsHandler,
      CloseWaitingRoomHandler closeWaitingRoomHandler,
      ExpireGrantsHandler expireGrantsHandler,
      WaitingRoomRepository waitingRoomRepository,
      SpringDataSchedulerLeaseRepository leaseRepository,
      SpringDataAdmissionInboxRepository inboxRepository,
      TransactionRunner transactions,
      RedisAdmissionAcceleratedReadPort redisReadPort,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String catalogRepliesQueueName,
      String campaignRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.holderId =
        (holderId == null || holderId.isBlank())
            ? "admission-" + UuidAdmissionIdGenerator.nextUuidV7()
            : holderId.trim();
    this.openWaitingRoomHandler =
        Objects.requireNonNull(openWaitingRoomHandler, "openWaitingRoomHandler required");
    this.freezeCohortHandler =
        Objects.requireNonNull(freezeCohortHandler, "freezeCohortHandler required");
    this.issueGrantsHandler =
        Objects.requireNonNull(issueGrantsHandler, "issueGrantsHandler required");
    this.closeWaitingRoomHandler =
        Objects.requireNonNull(closeWaitingRoomHandler, "closeWaitingRoomHandler required");
    this.expireGrantsHandler =
        Objects.requireNonNull(expireGrantsHandler, "expireGrantsHandler required");
    this.waitingRoomRepository =
        Objects.requireNonNull(waitingRoomRepository, "waitingRoomRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.redisReadPort = Objects.requireNonNull(redisReadPort, "redisReadPort required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.campaignRepliesQueueName =
        Objects.requireNonNull(campaignRepliesQueueName, "campaignRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
    this.executor = Executors.newScheduledThreadPool(4);
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::pollCommandsSafe, 300, 400, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runCohortFreezeSafe, 500, 1_000, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runGrantIssuanceSafe, 600, 1_000, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::runGrantExpirySafe, 1_500, 5_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "AdmissionRuntimeWorkers started holder={} queue={} (freeze + AIMD grants + expiry)",
        holderId,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void pollCommandsSafe() {
    try {
      pollCommands();
    } catch (Throwable ex) {
      LOGGER.warn("Admission command poll cycle error: {}", ex.getMessage());
    }
  }

  private void runCohortFreezeSafe() {
    try {
      runCohortFreezeCycle();
    } catch (Throwable ex) {
      LOGGER.warn("Admission cohort freeze cycle error: {}", ex.getMessage());
    }
  }

  private void runGrantIssuanceSafe() {
    try {
      runGrantIssuanceCycle();
    } catch (Throwable ex) {
      LOGGER.warn("Admission grant issuance cycle error: {}", ex.getMessage());
    }
  }

  private void runGrantExpirySafe() {
    try {
      runGrantExpiryCycle();
    } catch (Throwable ex) {
      LOGGER.warn("Admission grant expiry cycle error: {}", ex.getMessage());
    }
  }

  public void runCohortFreezeCycle() {
    if (!tryAcquireOrRenewLease(LEASE_FREEZE)) {
      return;
    }
    Instant now = clock.instant();
    List<WaitingRoom> ready =
        transactions.execute(() -> waitingRoomRepository.findRoomsReadyToFreeze(now));
    for (WaitingRoom room : ready) {
      try {
        var result = freezeCohortHandler.handle(new FreezeCohortCommand(room.campaignId()));
        if (result.rankedPrequeueCount() > 0) {
          List<QueueEntry> ranked =
              transactions.execute(
                  () -> waitingRoomRepository.findWaitingEntriesOrdered(room.campaignId(), 10_000));
          redisReadPort.syncWaitingQueueZset(room.campaignId(), ranked);
        }
        redisReadPort.evictCampaign(room.campaignId());
      } catch (RuntimeException ex) {
        LOGGER.warn("Cohort freeze failed for campaign={}: {}", room.campaignId(), ex.getMessage());
      }
    }
  }

  public void runGrantIssuanceCycle() {
    if (!tryAcquireOrRenewLease(LEASE_ISSUE)) {
      return;
    }
    Instant now = clock.instant();
    List<WaitingRoom> ready =
        transactions.execute(() -> waitingRoomRepository.findRoomsReadyToIssue(now));
    for (WaitingRoom room : ready) {
      try {
        int activeUnused =
            (int)
                Math.min(
                    Integer.MAX_VALUE,
                    transactions.execute(
                        () ->
                            waitingRoomRepository.countActiveUnusedGrants(room.campaignId(), now)));
        CapacitySignals signals = new CapacitySignals(now, 25L, 0L, 1_000, activeUnused, false);
        var result = issueGrantsHandler.handle(new IssueGrantsCommand(room.campaignId(), signals));
        if (result.issuedCount() > 0) {
          redisReadPort.evictCampaign(room.campaignId());
        }
      } catch (RuntimeException ex) {
        LOGGER.warn(
            "Grant issuance failed for campaign={}: {}", room.campaignId(), ex.getMessage());
      }
    }
  }

  public void runGrantExpiryCycle() {
    if (!tryAcquireOrRenewLease(LEASE_EXPIRE)) {
      return;
    }
    var result = expireGrantsHandler.handle(new ExpireGrantsCommand(500));
    if (result.expiredGrants() > 0) {
      LOGGER.info("Expired {} unused admission grants", result.expiredGrants());
    }
  }

  public void pollCommands() {
    try {
      String qUrl = queueUrl(commandsQueueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleMessage(msg.messageId(), msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Admission SQS poll error: {}", ex.getMessage());
    }
  }

  private boolean handleMessage(String sqsMessageId, String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawOpId = root.path("operationId").asText("");
      UUID opId =
          parseUuidOrDerived(
              rawOpId,
              (sqsMessageId != null && !sqsMessageId.isBlank()) ? sqsMessageId + ":op" : body);
      UUID msgId =
          parseUuidOrDerived(
              root.path("eventId").asText(root.path("messageId").asText("")),
              (sqsMessageId != null && !sqsMessageId.isBlank())
                  ? sqsMessageId
                  : (type + ":" + opId));
      Instant now = clock.instant();

      if ("OpenWaitingRoom".equals(type)
          || "CampaignActivationRequested".equals(type)
          || "PrepareWaitingRoom".equals(type)) {
        UUID campId = UUID.fromString(payload.path("campaignId").asText());
        long revision = payload.path("revision").asLong(0L);
        String policy = payload.path("queueOrderPolicy").asText("RANDOMIZED_PREQUEUE_THEN_FIFO");
        Instant startsAt =
            payload.hasNonNull("startsAt") ? Instant.parse(payload.get("startsAt").asText()) : now;
        Instant endsAt =
            payload.hasNonNull("endsAt")
                ? Instant.parse(payload.get("endsAt").asText())
                : now.plusSeconds(3600);
        Instant prequeueAt =
            payload.hasNonNull("prequeueOpensAt")
                ? Instant.parse(payload.get("prequeueOpensAt").asText())
                : startsAt.minusSeconds(300);
        int permitTtl = payload.path("permitTtlSeconds").asInt(600);
        openWaitingRoomHandler.handle(
            new OpenWaitingRoomCommand(campId, policy, prequeueAt, startsAt, endsAt, permitTtl));
        Set<UUID> linkedPerfIds = extractPerformanceIds(payload);
        if (!linkedPerfIds.isEmpty()) {
          transactions.executeVoid(
              () -> waitingRoomRepository.linkRoomPerformances(campId, linkedPerfIds));
        }
        recordInboxIfNew(msgId, "CAMPAIGN", opId, type, now);
        redisReadPort.evictCampaign(campId);
        publishKafkaIfEnabled(campId.toString(), body);
        sendReply(
            campaignRepliesQueueName,
            campId.toString(),
            "camp-adm-ack-" + campId + "-" + opId,
            "CampaignActivationAck",
            campId.toString(),
            opId.toString(),
            revision);
        return true;
      }

      if ("CloseWaitingRoom".equals(type)) {
        UUID campId = UUID.fromString(payload.path("campaignId").asText());
        String reason = payload.path("reason").asText("CAMPAIGN_CLOSED");
        closeWaitingRoomHandler.handle(new CloseWaitingRoomCommand(campId, reason));
        recordInboxIfNew(msgId, "CAMPAIGN", opId, type, now);
        redisReadPort.evictCampaign(campId);
        publishKafkaIfEnabled(campId.toString(), body);
        return true;
      }

      if ("PerformanceCancellationBarrier".equals(type)
          || "CloseWaitingRoomForPerformance".equals(type)) {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        String reason = payload.path("reason").asText("PERFORMANCE_CANCELLED");
        List<UUID> affectedCampaigns =
            transactions.execute(
                () -> waitingRoomRepository.findCampaignIdsByPerformanceId(perfId));
        for (UUID campId : affectedCampaigns) {
          closeWaitingRoomHandler.handle(new CloseWaitingRoomCommand(campId, reason));
          redisReadPort.evictCampaign(campId);
        }
        recordInboxIfNew(msgId, "CATALOG", opId, type, now);
        publishKafkaIfEnabled(perfId.toString(), body);
        sendReply(
            catalogRepliesQueueName,
            perfId.toString(),
            "cancel-ack-adm-" + perfId + "-" + opId,
            "CancellationBarrierAck",
            perfId.toString(),
            opId.toString(),
            0L);
        return true;
      }
      LOGGER.warn("Ignoring unsupported admission command type={}", type);
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Malformed admission SQS message left for DLQ redrive: {}", ex.getMessage());
      return false;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return false;
    } catch (ExecutionException | TimeoutException | RuntimeException ex) {
      LOGGER.warn("Transient admission SQS failure (will retry): {}", ex.getMessage());
      return false;
    }
  }

  private boolean tryAcquireOrRenewLease(String leaseKey) {
    return transactions.execute(
        () -> {
          Instant now = clock.instant();
          Instant until = now.plus(LEASE_DURATION);
          var existing = leaseRepository.findByLeaseKeyForUpdate(leaseKey);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(new SchedulerLeaseJpaEntity(leaseKey, holderId, until));
            return true;
          }
          SchedulerLeaseJpaEntity lease = existing.get();
          if (holderId.equals(lease.getHolderId()) || !lease.getLeaseUntil().isAfter(now)) {
            lease.setHolderId(holderId);
            lease.setLeaseUntil(until);
            leaseRepository.saveAndFlush(lease);
            return true;
          }
          return false;
        });
  }

  private void recordInboxIfNew(
      UUID messageId, String producer, UUID operationId, String messageType, Instant now) {
    transactions.executeVoid(
        () -> {
          if (!inboxRepository.existsById(messageId)) {
            inboxRepository.saveAndFlush(
                new AdmissionInboxJpaEntity(messageId, producer, operationId, messageType, now));
          }
        });
  }

  private void publishKafkaIfEnabled(String key, String body)
      throws ExecutionException, InterruptedException, TimeoutException {
    if (!kafkaRelayEnabled) {
      return;
    }
    kafkaTemplate.send(eventsTopic, key, body).get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  private void sendReply(
      String queueName,
      String groupId,
      String dedupeId,
      String replyType,
      String aggregateId,
      String operationId,
      long revision)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("replyType", replyType);
    map.put("aggregateId", aggregateId);
    map.put("participant", "ADMISSION");
    map.put("operationId", operationId);
    map.put("revision", revision);
    sqsClient.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(queueUrl(queueName))
            .messageGroupId(groupId)
            .messageDeduplicationId(dedupeId)
            .messageBody(objectMapper.writeValueAsString(map))
            .build());
  }

  private String queueUrl(String queueName) {
    return queueUrlCache.computeIfAbsent(
        queueName,
        name ->
            sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(name).build()).queueUrl());
  }

  private static Set<UUID> extractPerformanceIds(JsonNode payload) {
    Set<UUID> result = new LinkedHashSet<>();
    if (payload.hasNonNull("performanceId")) {
      try {
        result.add(UUID.fromString(payload.get("performanceId").asText()));
      } catch (IllegalArgumentException ex) {
        LOGGER.debug("Ignoring invalid performanceId in admission payload");
      }
    }
    JsonNode offers = payload.path("offers");
    if (offers.isArray()) {
      for (JsonNode offer : offers) {
        if (offer.hasNonNull("performanceId")) {
          try {
            result.add(UUID.fromString(offer.get("performanceId").asText()));
          } catch (IllegalArgumentException ex) {
            LOGGER.debug("Ignoring invalid offer performanceId in admission payload");
          }
        }
      }
    }
    return result;
  }

  private static UUID parseUuidOrDerived(String raw, String fallbackSeed) {
    try {
      if (raw != null && !raw.isBlank()) {
        return UUID.fromString(raw.trim());
      }
    } catch (IllegalArgumentException ex) {
      LOGGER.debug("Invalid UUID '{}'; deriving deterministic fallback UUID", raw);
    }
    return UUID.nameUUIDFromBytes(fallbackSeed.getBytes(StandardCharsets.UTF_8));
  }
}
