package ticketing.campaign.modules.campaign.infrastructure.messaging;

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
import java.util.Optional;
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
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignCommand;
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationCommand;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers.DeactivatePerformanceOffersCommand;
import ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers.DeactivatePerformanceOffersHandler;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignInboxDeadLetterJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignKafkaOutboxCursorJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignKafkaOutboxJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignOfferJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignOutboxGroupCursorJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignOutboxJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignSchedulerLeaseJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignUuidGenerator;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SalesCampaignJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxDeadLetterRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxGroupBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRetryStateRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxGroupCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignSchedulerLeaseRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

/**
 * Production Sales Campaign runtime worker (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05):
 *
 * <ul>
 *   <li>3-phase per-group cursor SQS + Kafka outbox relay without holding DB locks across broker
 *       RPCs, plus fenced Kafka outbox retention pruning.
 *   <li>SQS FIFO batch consumers for {@code campaign-replies.fifo} and {@code
 *       campaign-commands.fifo} requesting {@code MESSAGE_GROUP_ID}, short-circuiting same-group
 *       tail messages with visibility reset, quarantining poison prerequisites via {@code
 *       inbox_group_barriers}, failing closed on unknown commands/replies, and recording atomic
 *       inbox entries inside command handling.
 * </ul>
 */
public final class CampaignMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(CampaignMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final long LEASE_SECONDS = 25L;
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_KAFKA_PRUNE = "campaign-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataCampaignOutboxRepository outboxRepository;
  private final SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataCampaignInboxRepository inboxRepository;
  private final SpringDataCampaignInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataCampaignInboxRetryStateRepository retryStateRepository;
  private final SpringDataCampaignInboxDeadLetterRepository deadLetterRepository;
  private final SpringDataCampaignSchedulerLeaseRepository leaseRepository;
  private final SpringDataSalesCampaignRepository campaignRepository;
  private final SpringDataCampaignOfferRepository offerRepository;
  private final TransactionRunner transactions;
  private final CompleteCampaignActivationHandler completeActivationHandler;
  private final CloseCampaignHandler closeCampaignHandler;
  private final Optional<DeactivatePerformanceOffersHandler> deactivatePerformanceOffersHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String repliesQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final String instanceId = "campaign-" + CampaignUuidGenerator.nextUuidV7();
  private final ConcurrentHashMap<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(4);

  private record ClaimedSqsGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<CampaignOutboxJpaEntity> rows) {}

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<CampaignKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String messageType, String reason) {}

  public CampaignMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCampaignInboxRetryStateRepository retryStateRepository,
      SpringDataCampaignInboxDeadLetterRepository deadLetterRepository,
      SpringDataCampaignSchedulerLeaseRepository leaseRepository,
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      TransactionRunner transactions,
      CompleteCampaignActivationHandler completeActivationHandler,
      CloseCampaignHandler closeCampaignHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String repliesQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this(
        enabled,
        kafkaRelayEnabled,
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        inboxRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        leaseRepository,
        campaignRepository,
        offerRepository,
        transactions,
        completeActivationHandler,
        closeCampaignHandler,
        null,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        commandsQueueName,
        repliesQueueName,
        catalogRepliesQueueName,
        eventsTopic);
  }

  public CampaignMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataCampaignOutboxRepository outboxRepository,
      SpringDataCampaignOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataCampaignKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataCampaignKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataCampaignInboxRepository inboxRepository,
      SpringDataCampaignInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataCampaignInboxRetryStateRepository retryStateRepository,
      SpringDataCampaignInboxDeadLetterRepository deadLetterRepository,
      SpringDataCampaignSchedulerLeaseRepository leaseRepository,
      SpringDataSalesCampaignRepository campaignRepository,
      SpringDataCampaignOfferRepository offerRepository,
      TransactionRunner transactions,
      CompleteCampaignActivationHandler completeActivationHandler,
      CloseCampaignHandler closeCampaignHandler,
      DeactivatePerformanceOffersHandler deactivatePerformanceOffersHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String repliesQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sqsCursorRepository =
        Objects.requireNonNull(sqsCursorRepository, "sqsCursorRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.inboxRepository = Objects.requireNonNull(inboxRepository, "inboxRepository required");
    this.groupBarrierRepository =
        Objects.requireNonNull(groupBarrierRepository, "groupBarrierRepository required");
    this.retryStateRepository =
        Objects.requireNonNull(retryStateRepository, "retryStateRepository required");
    this.deadLetterRepository =
        Objects.requireNonNull(deadLetterRepository, "deadLetterRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.campaignRepository =
        Objects.requireNonNull(campaignRepository, "campaignRepository required");
    this.offerRepository = Objects.requireNonNull(offerRepository, "offerRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.completeActivationHandler =
        Objects.requireNonNull(completeActivationHandler, "completeActivationHandler required");
    this.closeCampaignHandler =
        Objects.requireNonNull(closeCampaignHandler, "closeCampaignHandler required");
    this.deactivatePerformanceOffersHandler =
        Optional.ofNullable(deactivatePerformanceOffersHandler);
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutboxSafe, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollRepliesSafe, 400, 400, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollCommandsSafe, 450, 450, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::pruneKafkaOutboxSafe, 60_000, 300_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "CampaignMessagingRuntimeWorker started holder={} (3-phase outbox + {} + {})",
        instanceId,
        repliesQueueName,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void relayOutboxSafe() {
    try {
      relayOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign outbox relay cycle error: {}", ex.getMessage());
    }
  }

  private void pollRepliesSafe() {
    try {
      pollReplies();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign reply poll cycle error: {}", ex.getMessage());
    }
  }

  private void pollCommandsSafe() {
    try {
      pollCommands();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign command poll cycle error: {}", ex.getMessage());
    }
  }

  private void pruneKafkaOutboxSafe() {
    try {
      pruneKafkaOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Campaign kafka_outbox_events prune error: {}", ex.getMessage());
    }
  }

  public void relayOutbox() {
    relaySqsGroups();
    if (kafkaRelayEnabled) {
      relayKafkaGroups();
    }
  }

  private void relaySqsGroups() {
    Instant claimNow = clock.instant();
    List<ClaimedSqsGroup> claimed =
        transactions.execute(
            () -> {
              List<CampaignOutboxGroupCursorJpaEntity> cursors =
                  sqsCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedSqsGroup> groups = new ArrayList<>(cursors.size());
              for (CampaignOutboxGroupCursorJpaEntity cursor : cursors) {
                List<CampaignOutboxJpaEntity> rows =
                    outboxRepository.findContiguousPendingForGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getLastIssuedSeq(),
                        MAX_ROWS_PER_GROUP);
                groups.add(
                    new ClaimedSqsGroup(
                        cursor.getGroupKey(),
                        cursor.getLastPublishedSeq(),
                        cursor.getFenceToken(),
                        cursor.getAttemptCount(),
                        rows));
              }
              return groups;
            });

    for (ClaimedSqsGroup group : claimed) {
      long expectedSeq = group.lastPublishedSeq() + 1L;
      long ackedSeq = group.lastPublishedSeq();
      String failureMessage = null;
      for (CampaignOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body =
              buildEnvelope(
                  row.getId(),
                  row.getEventType(),
                  row.getAggregateId(),
                  row.getOperationId(),
                  row.getPayloadJson());
          String queue = normalizeFifoQueue(row.getTopicOrQueue());
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(queue))
                  .messageGroupId(row.getPartitionOrGroupKey())
                  .messageDeduplicationId(row.getId().toString())
                  .messageBody(body)
                  .build());
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (JsonProcessingException | RuntimeException ex) {
          failureMessage =
              ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
          LOGGER.warn(
              "Campaign SQS outbox relay error group={} id={} seq={}: {}",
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
      transactions.execute(
          () -> {
            if (finalAckedSeq > group.lastPublishedSeq()) {
              outboxRepository.markPublishedUpTo(group.groupKey(), finalAckedSeq, finishNow);
            }
            if (finalError == null) {
              sqsCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAckedSeq, finishNow);
            } else {
              Instant nextAt = finishNow.plus(computeBackoff(group.attemptCount() + 1));
              sqsCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAckedSeq,
                  nextAt,
                  truncate(finalError, 512),
                  MAX_OUTBOX_ATTEMPTS);
            }
            return null;
          });
    }
  }

  private void relayKafkaGroups() {
    Instant claimNow = clock.instant();
    List<ClaimedKafkaGroup> claimed =
        transactions.execute(
            () -> {
              List<CampaignKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      instanceId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (CampaignKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<CampaignKafkaOutboxJpaEntity> rows =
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
      for (CampaignKafkaOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Kafka outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body =
              buildEnvelope(
                  row.getId(),
                  row.getEventType(),
                  row.getAggregateId(),
                  row.getOperationId(),
                  row.getPayloadJson());
          String targetTopic =
              (row.getTopic() == null || row.getTopic().isBlank()) ? eventsTopic : row.getTopic();
          kafkaTemplate
              .send(targetTopic, row.getPartitionKey(), body)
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
              "Campaign Kafka outbox relay error group={} id={} seq={}: {}",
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
      transactions.execute(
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
            return null;
          });
    }
  }

  public void pollReplies() {
    pollFifoQueue(repliesQueueName, this::handleReply);
  }

  public void pollCommands() {
    pollFifoQueue(commandsQueueName, this::handleCommand);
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
      LOGGER.info("Pruned {} expired campaign kafka_outbox_events rows", deleted);
    }
  }

  private void pollFifoQueue(
      String queueName, java.util.function.Function<Message, InboundOutcome> handler) {
    try {
      String qUrl = queueUrl(queueName);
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
          stageDependentDeadLetter(queueName, groupId, msg);
          deleteMessage(qUrl, msg);
          continue;
        }
        InboundOutcome outcome = handler.apply(msg);
        if (outcome.disposition() == InboundDisposition.SUCCEEDED) {
          deleteMessage(qUrl, msg);
        } else if (outcome.disposition() == InboundDisposition.PERMANENT_POISON) {
          quarantinePoisonMessage(queueName, groupId, outcome, msg.body());
          quarantinedInBatch.add(groupId);
          deleteMessage(qUrl, msg);
        } else {
          int attempts = recordTransientFailure(outcome.messageId(), groupId, outcome.reason());
          if (attempts >= MAX_INBOX_TRANSIENT_ATTEMPTS) {
            quarantinePoisonMessage(queueName, groupId, outcome, msg.body());
            quarantinedInBatch.add(groupId);
            deleteMessage(qUrl, msg);
          } else {
            failedGroups.add(groupId);
          }
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Campaign SQS poll error queue={}: {}", queueName, ex.getMessage());
    }
  }

  private InboundOutcome handleReply(Message msg) {
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String replyType = "UNKNOWN";
    try {
      JsonNode node = objectMapper.readTree(msg.body());
      replyType = node.path("replyType").asText("");
      if (!"CampaignActivationAck".equals(replyType)) {
        LOGGER.error(
            "Unrecognized campaign replyType={} (failing closed -> quarantining group)", replyType);
        return new InboundOutcome(
            InboundDisposition.PERMANENT_POISON,
            msgId,
            replyType.isBlank() ? "MISSING_REPLY_TYPE" : replyType,
            "UNRECOGNIZED_REPLY_TYPE:" + replyType);
      }
      UUID campaignId = UUID.fromString(node.path("aggregateId").asText());
      String participant = node.path("participant").asText("INVENTORY");
      UUID opId = parseUuidOrDerived(node.path("operationId").asText(""), msg.messageId() + ":op");
      msgId =
          parseUuidOrDerived(
              node.path("messageId").asText(node.path("eventId").asText("")),
              replyType + ":" + campaignId + ":" + participant + ":" + opId);
      long revision = node.path("revision").asLong(0L);
      if (revision <= 0L) {
        revision =
            transactions.execute(
                () ->
                    campaignRepository
                        .findById(campaignId)
                        .map(SalesCampaignJpaEntity::getRevision)
                        .orElse(1L));
      }
      completeActivationHandler.handle(
          new CompleteCampaignActivationCommand(campaignId, revision, participant, msgId, opId));
      return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, replyType, null);
    } catch (JsonProcessingException | IllegalArgumentException | CampaignDomainException ex) {
      LOGGER.error("Permanent malformed campaign reply type={}: {}", replyType, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, msgId, replyType, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient failure handling campaign reply type={} (will retry): {}",
          replyType,
          ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, msgId, replyType, truncate(ex.getMessage(), 512));
    }
  }

  private InboundOutcome handleCommand(Message msg) {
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
      String rawEventId = root.path("eventId").asText("");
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

      if ("CancelPerformanceCampaigns".equals(type)
          || "PerformanceCancellationBarrier".equals(type)) {
        UUID perfId = UUID.fromString(payload.path("performanceId").asText());
        String reason = payload.path("reason").asText("PERFORMANCE_CANCELLED");
        Set<UUID> campaignIds =
            transactions.execute(
                () -> {
                  Set<UUID> ids = new LinkedHashSet<>();
                  for (CampaignOfferJpaEntity offer : offerRepository.findByPerformanceId(perfId)) {
                    ids.add(offer.getCampaignId());
                  }
                  return ids;
                });
        if (deactivatePerformanceOffersHandler.isPresent()) {
          // AUD-22: Atomic inbox + selective per-performance offer deactivation!
          deactivatePerformanceOffersHandler
              .get()
              .handle(
                  new DeactivatePerformanceOffersCommand(
                      perfId, campaignIds, reason, finalMsgId, opId));
        } else {
          if (Boolean.TRUE.equals(
              transactions.execute(() -> inboxRepository.existsById(finalMsgId)))) {
            return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
          }
          for (UUID campId : campaignIds) {
            SalesCampaignJpaEntity entity =
                transactions.execute(() -> campaignRepository.findById(campId).orElse(null));
            if (entity != null
                && ("ACTIVATING".equals(entity.getStatus())
                    || "ACTIVE".equals(entity.getStatus()))) {
              closeCampaignHandler.handle(new CloseCampaignCommand(campId, reason, opId));
            }
          }
          transactions.execute(
              () -> {
                inboxRepository.insertIgnore(
                    finalMsgId, "event-catalog-service", opId, finalType, clock.instant());
                return null;
              });
        }
        Map<String, Object> ack = new LinkedHashMap<>();
        ack.put("replyType", "CancellationBarrierAck");
        ack.put("aggregateId", perfId.toString());
        ack.put("participant", "CAMPAIGN");
        ack.put("operationId", opId.toString());
        ack.put("sealedReservationCount", 0);
        sqsClient.sendMessage(
            SendMessageRequest.builder()
                .queueUrl(queueUrl(catalogRepliesQueueName))
                .messageGroupId(perfId.toString())
                .messageDeduplicationId("cancel-ack-camp-" + perfId + "-" + opId)
                .messageBody(objectMapper.writeValueAsString(ack))
                .build());
        return new InboundOutcome(InboundDisposition.SUCCEEDED, finalMsgId, finalType, null);
      }
      LOGGER.error(
          "Unrecognized campaign commandType={} (failing closed -> quarantining group)", type);
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON,
          finalMsgId,
          type.isBlank() ? "MISSING_COMMAND_TYPE" : type,
          "UNRECOGNIZED_COMMAND_TYPE:" + type);
    } catch (JsonProcessingException | IllegalArgumentException | CampaignDomainException ex) {
      LOGGER.error("Permanent malformed campaign command type={}: {}", type, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON, msgId, type, truncate(ex.getMessage(), 512));
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient failure handling campaign command type={} (will retry): {}",
          type,
          ex.getMessage());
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
    UUID deadLetterId = CampaignUuidGenerator.nextUuidV7();
    String reason = outcome.reason() != null ? outcome.reason() : "POISON_MESSAGE";
    transactions.execute(
        () -> {
          groupBarrierRepository.quarantineGroup(
              groupId, outcome.messageId(), outcome.messageType(), reason, now);
          deadLetterRepository.saveAndFlush(
              new CampaignInboxDeadLetterJpaEntity(
                  deadLetterId,
                  outcome.messageId(),
                  groupId,
                  outcome.messageType(),
                  payloadJson,
                  reason,
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, outcome.messageId(), payloadJson);
  }

  private void stageDependentDeadLetter(String queueName, String groupId, Message msg) {
    Instant now = clock.instant();
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    String messageType = "DEPENDENT_ON_QUARANTINED_GROUP";
    try {
      JsonNode node = objectMapper.readTree(msg.body());
      messageType =
          node.path("commandType")
              .asText(node.path("replyType").asText("DEPENDENT_ON_QUARANTINED_GROUP"));
    } catch (JsonProcessingException ex) {
      LOGGER.debug(
          "Could not parse dependent campaign dead-letter group={}: {}", groupId, ex.getMessage());
    }
    final String finalType = messageType;
    UUID deadLetterId = CampaignUuidGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          deadLetterRepository.saveAndFlush(
              new CampaignInboxDeadLetterJpaEntity(
                  deadLetterId,
                  msgId,
                  groupId,
                  finalType,
                  msg.body(),
                  "PREREQUISITE_GROUP_QUARANTINED",
                  now));
          return null;
        });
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

  private String buildEnvelope(
      UUID eventId, String eventType, UUID aggregateId, UUID operationId, String payloadJson)
      throws JsonProcessingException {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("eventId", eventId.toString());
    env.put("commandType", eventType);
    env.put("eventType", eventType);
    env.put("aggregateId", aggregateId.toString());
    env.put("operationId", operationId != null ? operationId.toString() : eventId.toString());
    env.put("payload", objectMapper.readTree(payloadJson));
    return objectMapper.writeValueAsString(env);
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseName) {
    Instant now = clock.instant();
    return transactions.execute(
        () -> {
          Optional<CampaignSchedulerLeaseJpaEntity> existing =
              leaseRepository.findByLeaseNameForUpdate(leaseName);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new CampaignSchedulerLeaseJpaEntity(
                    leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now, 1L));
            return OptionalLong.of(1L);
          }
          CampaignSchedulerLeaseJpaEntity lease = existing.get();
          if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
            long fence = lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(fence);
          }
          return OptionalLong.empty();
        });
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

  private static String normalizeFifoQueue(String raw) {
    if (raw != null && raw.endsWith(".fifo")) {
      String prefix = raw.substring(0, raw.length() - 5).replace('.', '-');
      return prefix + ".fifo";
    }
    return raw;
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
