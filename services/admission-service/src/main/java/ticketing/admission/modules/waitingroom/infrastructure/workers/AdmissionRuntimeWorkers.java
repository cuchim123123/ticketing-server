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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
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
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.UuidAdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.AdmissionInboxDeadLetterJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.AdmissionKafkaOutboxCursorJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.AdmissionKafkaOutboxJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SchedulerLeaseJpaEntity;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxDeadLetterRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxGroupBarrierRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRetryStateRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxCursorRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataSchedulerLeaseRepository;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

/**
 * Production runtime workers for {@code admission-service} (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05,
 * AUD-06):
 *
 * <ul>
 *   <li>SQS FIFO batch command consumer requesting {@code MESSAGE_GROUP_ID}, short-circuiting
 *       same-group tail messages with visibility reset, quarantining poison prerequisites via
 *       {@code inbox_group_barriers}, failing closed on unknown commands, and writing atomic inbox
 *       rows inside handler transactions.
 *   <li>3-phase per-group cursor Kafka outbox relay from {@code kafka_outbox_events} when {@code
 *       kafkaRelayEnabled=true} (Debezium {@code outbox-admission} streams the same table when
 *       {@code false}), plus fenced Kafka retention pruning.
 *   <li>Fenced, deadline-bounded DB-leased cohort freeze, AIMD grant issuance, and grant expiry.
 * </ul>
 */
public final class AdmissionRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(AdmissionRuntimeWorkers.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration LEASE_DURATION = Duration.ofSeconds(15);
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_FREEZE = "admission-cohort-freeze";
  private static final String LEASE_ISSUE = "admission-grant-issuer";
  private static final String LEASE_EXPIRE = "admission-grant-expiry";
  private static final String LEASE_REVOKE_SWEEP = "admission-binding-revoke-sweep";
  private static final String LEASE_KAFKA_PRUNE = "admission-kafka-outbox-prune";
  private static final long MAX_SIGNAL_STALENESS_SECONDS = 10L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final String holderId;
  private final OpenWaitingRoomHandler openWaitingRoomHandler;
  private final FreezeCohortHandler freezeCohortHandler;
  private final IssueGrantsHandler issueGrantsHandler;
  private final CloseWaitingRoomHandler closeWaitingRoomHandler;
  private final ExpireGrantsHandler expireGrantsHandler;
  private final WaitingRoomRepository waitingRoomRepository;
  private final java.util.Optional<InventoryBindingGatewayPort> inventoryGateway;
  private final SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataSchedulerLeaseRepository leaseRepository;
  private final SpringDataAdmissionInboxRepository inboxRepository;
  private final SpringDataAdmissionInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataAdmissionInboxRetryStateRepository retryStateRepository;
  private final SpringDataAdmissionInboxDeadLetterRepository deadLetterRepository;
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
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(6);

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<AdmissionKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String commandType, String reason) {}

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
      SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataSchedulerLeaseRepository leaseRepository,
      SpringDataAdmissionInboxRepository inboxRepository,
      SpringDataAdmissionInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataAdmissionInboxRetryStateRepository retryStateRepository,
      SpringDataAdmissionInboxDeadLetterRepository deadLetterRepository,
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
    this(
        enabled,
        kafkaRelayEnabled,
        holderId,
        openWaitingRoomHandler,
        freezeCohortHandler,
        issueGrantsHandler,
        closeWaitingRoomHandler,
        expireGrantsHandler,
        waitingRoomRepository,
        null,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        leaseRepository,
        inboxRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        transactions,
        redisReadPort,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        commandsQueueName,
        catalogRepliesQueueName,
        campaignRepliesQueueName,
        eventsTopic);
  }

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
      InventoryBindingGatewayPort inventoryGateway,
      SpringDataAdmissionKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataAdmissionKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataSchedulerLeaseRepository leaseRepository,
      SpringDataAdmissionInboxRepository inboxRepository,
      SpringDataAdmissionInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataAdmissionInboxRetryStateRepository retryStateRepository,
      SpringDataAdmissionInboxDeadLetterRepository deadLetterRepository,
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
    this.inventoryGateway = java.util.Optional.ofNullable(inventoryGateway);
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.groupBarrierRepository =
        Objects.requireNonNull(groupBarrierRepository, "groupBarrierRepository required");
    this.retryStateRepository =
        Objects.requireNonNull(retryStateRepository, "retryStateRepository required");
    this.deadLetterRepository =
        Objects.requireNonNull(deadLetterRepository, "deadLetterRepository required");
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
    executor.scheduleWithFixedDelay(
        this::runBindingRevocationSweepSafe, 1_000, 2_000, TimeUnit.MILLISECONDS);
    if (kafkaRelayEnabled) {
      executor.scheduleWithFixedDelay(this::relayKafkaOutboxSafe, 300, 300, TimeUnit.MILLISECONDS);
    }
    executor.scheduleWithFixedDelay(
        this::pruneKafkaOutboxSafe, 60_000, 300_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "AdmissionRuntimeWorkers started holder={} queue={} kafkaRelay={} (freeze + AIMD grants + expiry + outbox)",
        holderId,
        commandsQueueName,
        kafkaRelayEnabled);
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

  private void runBindingRevocationSweepSafe() {
    try {
      runBindingRevocationSweep();
    } catch (Throwable ex) {
      LOGGER.warn("Admission pending binding revocation sweep error: {}", ex.getMessage());
    }
  }

  private void relayKafkaOutboxSafe() {
    try {
      relayKafkaOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Admission Kafka outbox relay cycle error: {}", ex.getMessage());
    }
  }

  private void pruneKafkaOutboxSafe() {
    try {
      pruneKafkaOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Admission kafka_outbox_events prune error: {}", ex.getMessage());
    }
  }

  public void relayKafkaOutbox() {
    if (!kafkaRelayEnabled) {
      return;
    }
    Instant claimNow = clock.instant();
    List<ClaimedKafkaGroup> claimed =
        transactions.execute(
            () -> {
              List<AdmissionKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      holderId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (AdmissionKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<AdmissionKafkaOutboxJpaEntity> rows =
                    kafkaOutboxRepository.findContiguousRange(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getLastIssuedSeq(),
                        MAX_ROWS_PER_GROUP);
                groups.add(
                    new ClaimedKafkaGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getFenceToken(),
                        cursor.getAttemptCount(),
                        rows));
              }
              return groups;
            });

    for (ClaimedKafkaGroup group : claimed) {
      long expectedSeq = group.lastPublishedSeq() + 1L;
      long ackedSeq = group.lastPublishedSeq();
      String failureMessage = null;
      for (AdmissionKafkaOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Kafka outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          Map<String, Object> env = new LinkedHashMap<>();
          env.put("eventId", row.getId().toString());
          env.put("eventType", row.getEventType());
          env.put("aggregateId", row.getAggregateId().toString());
          env.put("payload", objectMapper.readTree(row.getPayloadJson()));
          String targetTopic =
              (row.getTopic() == null || row.getTopic().isBlank()) ? eventsTopic : row.getTopic();
          kafkaTemplate
              .send(targetTopic, row.getPartitionKey(), objectMapper.writeValueAsString(env))
              .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          failureMessage = "Interrupted during Kafka publish";
          break;
        } catch (JsonProcessingException
            | ExecutionException
            | TimeoutException
            | RuntimeException ex) {
          failureMessage =
              ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
          LOGGER.warn(
              "Admission Kafka outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              failureMessage);
          break;
        }
      }
      final long finalAckedSeq = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.executeVoid(
          () -> {
            if (finalAckedSeq > group.lastPublishedSeq()) {
              kafkaOutboxRepository.markPublishedUpTo(group.groupKey(), finalAckedSeq, finishNow);
            }
            if (finalError == null) {
              kafkaCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAckedSeq, finishNow);
            } else {
              Instant nextAt = finishNow.plus(computeBackoff(group.attemptCount() + 1));
              kafkaCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAckedSeq,
                  nextAt,
                  truncate(finalError, 512),
                  MAX_OUTBOX_ATTEMPTS);
            }
          });
    }
  }

  public void pruneKafkaOutbox() {
    if (tryAcquireOrRenewLease(LEASE_KAFKA_PRUNE).isEmpty()) {
      return;
    }
    Instant cutoff = clock.instant().minus(KAFKA_RETENTION);
    int deleted =
        transactions.execute(
            () ->
                kafkaRelayEnabled
                    ? kafkaOutboxRepository.pruneRelayedBefore(cutoff)
                    : kafkaOutboxRepository.pruneCdcBefore(cutoff));
    if (deleted > 0) {
      LOGGER.info("Pruned {} expired admission kafka_outbox_events rows", deleted);
    }
  }

  public void runCohortFreezeCycle() {
    Instant acquiredAt = clock.instant();
    if (tryAcquireOrRenewLease(LEASE_FREEZE).isEmpty()) {
      return;
    }
    Instant deadline = acquiredAt.plus(LEASE_DURATION).minusSeconds(3);
    List<WaitingRoom> ready =
        transactions.execute(() -> waitingRoomRepository.findRoomsReadyToFreeze(acquiredAt));
    for (WaitingRoom room : ready) {
      if (!clock.instant().isBefore(deadline)) {
        break;
      }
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
    Instant acquiredAt = clock.instant();
    if (tryAcquireOrRenewLease(LEASE_ISSUE).isEmpty()) {
      return;
    }
    Instant deadline = acquiredAt.plus(LEASE_DURATION).minusSeconds(3);
    List<WaitingRoom> ready =
        transactions.execute(() -> waitingRoomRepository.findRoomsReadyToIssue(acquiredAt));
    for (WaitingRoom room : ready) {
      if (!clock.instant().isBefore(deadline)) {
        break;
      }
      try {
        Instant now = clock.instant();
        int activeUnused =
            (int)
                Math.min(
                    Integer.MAX_VALUE,
                    transactions.execute(
                        () ->
                            waitingRoomRepository.countActiveUnusedGrants(room.campaignId(), now)));
        List<UUID> perfIds =
            transactions.execute(
                () -> waitingRoomRepository.findPerformanceIdsByCampaignId(room.campaignId()));
        if (inventoryGateway.isEmpty() || perfIds.isEmpty()) {
          LOGGER.debug(
              "Skipping grant issuance for campaign={} (fail-closed: missing Inventory telemetry gateway or linked performances)",
              room.campaignId());
          continue;
        }
        var signalsOpt = inventoryGateway.get().fetchCapacitySignals(perfIds, activeUnused);
        if (signalsOpt.isEmpty()) {
          LOGGER.warn(
              "Skipping grant issuance for campaign={} (fail-closed: Inventory capacity telemetry unavailable)",
              room.campaignId());
          continue;
        }
        CapacitySignals signals = signalsOpt.get();
        long ageSeconds = Duration.between(signals.observedAt(), now).toSeconds();
        if (ageSeconds > MAX_SIGNAL_STALENESS_SECONDS) {
          LOGGER.warn(
              "Skipping grant issuance for campaign={} (fail-closed: stale capacity telemetry age={}s)",
              room.campaignId(),
              ageSeconds);
          continue;
        }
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
    if (tryAcquireOrRenewLease(LEASE_EXPIRE).isEmpty()) {
      return;
    }
    var result = expireGrantsHandler.handle(new ExpireGrantsCommand(500));
    if (result.expiredGrants() > 0) {
      LOGGER.info("Expired {} unused admission grants", result.expiredGrants());
    }
  }

  public void runBindingRevocationSweep() {
    if (inventoryGateway.isEmpty()) {
      return;
    }
    Instant acquiredAt = clock.instant();
    if (tryAcquireOrRenewLease(LEASE_REVOKE_SWEEP).isEmpty()) {
      return;
    }
    Instant deadline = acquiredAt.plus(LEASE_DURATION).minusSeconds(3);
    List<GrantBinding> pending =
        transactions.execute(() -> waitingRoomRepository.findPendingRevocationBindings(100));
    for (GrantBinding b : pending) {
      if (!clock.instant().isBefore(deadline)) {
        break;
      }
      String outcome =
          inventoryGateway
              .get()
              .revokeBinding(
                  b.performanceId(), b.laneId(), b.laneBindingKey(), "REV-SWEEP-" + b.id());
      if ("UNUSED_REVOKED".equals(outcome) || "ALREADY_CONSUMED".equals(outcome)) {
        transactions.executeVoid(
            () -> waitingRoomRepository.clearBindingRevokePending(b.id(), clock.instant()));
      }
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
                      .messageSystemAttributeNames(MessageSystemAttributeName.MESSAGE_GROUP_ID)
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      Set<String> failedGroups = new HashSet<>();
      Set<String> quarantinedInBatch = new HashSet<>();
      for (Message msg : messages) {
        String groupId = extractGroupId(msg);
        if (failedGroups.contains(groupId)) {
          resetMessageVisibility(qUrl, msg);
          continue;
        }
        if (quarantinedInBatch.contains(groupId) || isGroupQuarantined(groupId)) {
          stageDependentDeadLetter(commandsQueueName, groupId, msg);
          deleteMessage(qUrl, msg);
          continue;
        }
        InboundOutcome outcome = handleMessage(msg);
        if (outcome.disposition() == InboundDisposition.SUCCEEDED) {
          deleteMessage(qUrl, msg);
        } else if (outcome.disposition() == InboundDisposition.PERMANENT_POISON) {
          quarantinePoisonMessage(commandsQueueName, groupId, outcome, msg.body());
          quarantinedInBatch.add(groupId);
          deleteMessage(qUrl, msg);
        } else {
          int attempts = recordTransientFailure(outcome.messageId(), groupId, outcome.reason());
          if (attempts >= MAX_INBOX_TRANSIENT_ATTEMPTS) {
            quarantinePoisonMessage(commandsQueueName, groupId, outcome, msg.body());
            quarantinedInBatch.add(groupId);
            deleteMessage(qUrl, msg);
          } else {
            failedGroups.add(groupId);
          }
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Admission SQS poll error: {}", ex.getMessage());
    }
  }

  private InboundOutcome handleMessage(Message msg) {
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String type = "UNKNOWN";
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawEventId = root.path("eventId").asText(root.path("messageId").asText(""));
      String rawOpId = root.path("operationId").asText("");
      UUID opId =
          parseUuidOrDerived(
              rawOpId,
              (msg.messageId() != null && !msg.messageId().isBlank())
                  ? msg.messageId() + ":op"
                  : msg.body());
      msgId =
          parseUuidOrDerived(
              rawEventId, !rawOpId.isBlank() ? type + ":" + rawOpId : type + ":" + msg.messageId());
      final UUID finalMsgId = msgId;
      final String finalType = type;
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
        String visibility = payload.path("visibility").asText("PUBLIC");
        Set<String> eligibleGroups = extractEligibleGroupIds(payload);
        Set<UUID> linkedPerfIds = extractPerformanceIds(payload);
        transactions.executeVoid(
            () -> {
              if (inboxRepository.insertIgnore(finalMsgId, "CAMPAIGN", opId, finalType, now) == 0) {
                return;
              }
              openWaitingRoomHandler.handle(
                  new OpenWaitingRoomCommand(
                      campId,
                      policy,
                      prequeueAt,
                      startsAt,
                      endsAt,
                      permitTtl,
                      visibility,
                      eligibleGroups));
              if (!linkedPerfIds.isEmpty()) {
                waitingRoomRepository.linkRoomPerformances(campId, linkedPerfIds);
              }
            });
        redisReadPort.evictCampaign(campId);
        sendReply(
            campaignRepliesQueueName,
            campId.toString(),
            "camp-adm-ack-" + campId + "-" + opId,
            "CampaignActivationAck",
            campId.toString(),
            opId.toString(),
            revision);
        return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
      }

      if ("CloseWaitingRoom".equals(type)) {
        UUID campId = UUID.fromString(payload.path("campaignId").asText());
        String reason = payload.path("reason").asText("CAMPAIGN_CLOSED");
        transactions.executeVoid(
            () -> {
              if (inboxRepository.insertIgnore(finalMsgId, "CAMPAIGN", opId, finalType, now) == 0) {
                return;
              }
              closeWaitingRoomHandler.handle(new CloseWaitingRoomCommand(campId, reason));
            });
        redisReadPort.evictCampaign(campId);
        return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
      }

      if ("PerformanceCancellationBarrier".equals(type)
          || "CloseWaitingRoomForPerformance".equals(type)) {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        String reason = payload.path("reason").asText("PERFORMANCE_CANCELLED");
        if (Boolean.TRUE.equals(
            transactions.execute(() -> inboxRepository.existsById(finalMsgId)))) {
          return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
        }
        List<UUID> affectedCampaigns =
            transactions.execute(
                () -> waitingRoomRepository.findCampaignIdsByPerformanceId(perfId));
        for (UUID campId : affectedCampaigns) {
          closeWaitingRoomHandler.handle(new CloseWaitingRoomCommand(campId, reason));
          redisReadPort.evictCampaign(campId);
        }
        sendReply(
            catalogRepliesQueueName,
            perfId.toString(),
            "cancel-ack-adm-" + perfId + "-" + opId,
            "CancellationBarrierAck",
            perfId.toString(),
            opId.toString(),
            0L);
        transactions.executeVoid(
            () -> inboxRepository.insertIgnore(finalMsgId, "CATALOG", opId, finalType, now));
        return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
      }

      LOGGER.error(
          "Unrecognized admission commandType={} (failing closed -> quarantining group)", type);
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON,
          finalMsgId,
          type.isBlank() ? "MISSING_COMMAND_TYPE" : type,
          "UNRECOGNIZED_COMMAND_TYPE:" + type);
    } catch (JsonProcessingException | IllegalArgumentException | AdmissionDomainException ex) {
      LOGGER.error("Permanent malformed admission command type={}: {}", type, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, msgId, type, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient admission SQS failure type={} (will retry): {}", type, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, msgId, type, truncate(ex.getMessage(), 512));
    }
  }

  private boolean isGroupQuarantined(String groupId) {
    return Boolean.TRUE.equals(
        transactions.execute(() -> groupBarrierRepository.isGroupQuarantined(groupId)));
  }

  private int recordTransientFailure(UUID messageId, String groupId, String reason) {
    Instant now = clock.instant();
    return transactions.execute(
        () ->
            retryStateRepository.incrementAttempt(messageId, groupId, truncate(reason, 512), now));
  }

  private void quarantinePoisonMessage(
      String queueName, String groupId, InboundOutcome outcome, String payloadJson) {
    Instant now = clock.instant();
    UUID deadLetterId = UuidAdmissionIdGenerator.nextUuidV7();
    String reason = outcome.reason() != null ? outcome.reason() : "POISON_COMMAND";
    transactions.executeVoid(
        () -> {
          groupBarrierRepository.quarantineGroup(
              groupId, outcome.messageId(), outcome.commandType(), reason, now);
          deadLetterRepository.saveAndFlush(
              new AdmissionInboxDeadLetterJpaEntity(
                  deadLetterId,
                  outcome.messageId(),
                  groupId,
                  outcome.commandType(),
                  payloadJson,
                  reason,
                  now));
        });
    forwardToDlqBestEffort(queueName, groupId, outcome.messageId(), payloadJson);
  }

  private void stageDependentDeadLetter(String queueName, String groupId, Message msg) {
    Instant now = clock.instant();
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String commandType = "DEPENDENT_ON_QUARANTINED_GROUP";
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      commandType =
          root.path("commandType")
              .asText(root.path("eventType").asText("DEPENDENT_ON_QUARANTINED_GROUP"));
    } catch (JsonProcessingException ex) {
      LOGGER.debug(
          "Could not parse dependent admission dead-letter group={}: {}", groupId, ex.getMessage());
    }
    final String finalType = commandType;
    UUID deadLetterId = UuidAdmissionIdGenerator.nextUuidV7();
    transactions.executeVoid(
        () ->
            deadLetterRepository.saveAndFlush(
                new AdmissionInboxDeadLetterJpaEntity(
                    deadLetterId,
                    msgId,
                    groupId,
                    finalType,
                    msg.body(),
                    "PREREQUISITE_GROUP_QUARANTINED",
                    now)));
    forwardToDlqBestEffort(queueName, groupId, msgId, msg.body());
  }

  private void forwardToDlqBestEffort(
      String mainQueueName, String groupId, UUID messageId, String body) {
    if (mainQueueName == null || !mainQueueName.endsWith(".fifo")) {
      return;
    }
    String dlqName = mainQueueName.substring(0, mainQueueName.length() - 5) + "-dlq.fifo";
    try {
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl(dlqName))
              .messageGroupId(groupId)
              .messageDeduplicationId("dlq-" + messageId)
              .messageBody(body)
              .build());
    } catch (RuntimeException ex) {
      LOGGER.debug(
          "DLQ forward skipped for queue={} messageId={}: {}", dlqName, messageId, ex.getMessage());
    }
  }

  private void resetMessageVisibility(String qUrl, Message msg) {
    try {
      sqsClient.changeMessageVisibility(
          ChangeMessageVisibilityRequest.builder()
              .queueUrl(qUrl)
              .receiptHandle(msg.receiptHandle())
              .visibilityTimeout(0)
              .build());
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Failed to reset visibility timeout for msg={}: {}", msg.messageId(), ex.getMessage());
    }
  }

  private void deleteMessage(String qUrl, Message msg) {
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(qUrl).receiptHandle(msg.receiptHandle()).build());
  }

  private String extractGroupId(Message msg) {
    if (msg.attributes() != null) {
      String attr = msg.attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID);
      if (attr != null && !attr.isBlank()) {
        return attr;
      }
    }
    return "default:" + (msg.messageId() != null ? msg.messageId() : "unknown");
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseKey) {
    return transactions.execute(
        () -> {
          Instant now = clock.instant();
          Instant until = now.plus(LEASE_DURATION);
          var existing = leaseRepository.findByLeaseKeyForUpdate(leaseKey);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new SchedulerLeaseJpaEntity(leaseKey, holderId, until, 1L));
            return OptionalLong.of(1L);
          }
          SchedulerLeaseJpaEntity lease = existing.get();
          if (holderId.equals(lease.getHolderId()) || !lease.getLeaseUntil().isAfter(now)) {
            long fence = lease.renew(holderId, until);
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(fence);
          }
          return OptionalLong.empty();
        });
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

  private static Duration computeBackoff(int attempts) {
    long millis = Math.min(30_000L, 500L * (1L << Math.min(6, Math.max(0, attempts - 1))));
    return Duration.ofMillis(millis);
  }

  private static String truncate(String raw, int max) {
    if (raw == null) {
      return "";
    }
    return raw.length() <= max ? raw : raw.substring(0, max);
  }

  private static Set<String> extractEligibleGroupIds(JsonNode payload) {
    Set<String> groups = new LinkedHashSet<>();
    for (String field : List.of("eligibleCustomerGroupIds", "eligibleGroupIds")) {
      JsonNode arr = payload.get(field);
      if (arr != null && arr.isArray()) {
        for (JsonNode n : arr) {
          String raw = n.asText("").trim();
          if (!raw.isEmpty()) {
            groups.add(raw);
          }
        }
      }
    }
    return groups;
  }

  private static Set<UUID> extractPerformanceIds(JsonNode payload) {
    Set<UUID> ids = new LinkedHashSet<>();
    if (payload.has("performanceIds") && payload.get("performanceIds").isArray()) {
      for (JsonNode n : payload.get("performanceIds")) {
        try {
          ids.add(UUID.fromString(n.asText()));
        } catch (IllegalArgumentException ignored) {
          LOGGER.debug("Ignoring invalid performanceId in waiting room payload: {}", n.asText());
        }
      }
    }
    if (payload.has("offers") && payload.get("offers").isArray()) {
      for (JsonNode offer : payload.get("offers")) {
        String raw = offer.path("performanceId").asText("");
        if (!raw.isBlank()) {
          try {
            ids.add(UUID.fromString(raw));
          } catch (IllegalArgumentException ignored) {
            LOGGER.debug("Ignoring invalid offer performanceId: {}", raw);
          }
        }
      }
    }
    if (payload.hasNonNull("performanceId")) {
      String raw = payload.get("performanceId").asText("");
      if (!raw.isBlank()) {
        try {
          ids.add(UUID.fromString(raw));
        } catch (IllegalArgumentException ignored) {
          LOGGER.debug("Ignoring invalid top-level performanceId: {}", raw);
        }
      }
    }
    return ids;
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
