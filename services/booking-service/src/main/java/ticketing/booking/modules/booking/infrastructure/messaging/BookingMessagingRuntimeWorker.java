package ticketing.booking.modules.booking.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeCommand;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeHandler;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultCommand;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultHandler;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationCommand;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledCommand;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingCommand;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsCommand;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsHandler;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsCommand;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsHandler;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingInboxDeadLetterJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingKafkaOutboxCursorJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingKafkaOutboxJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxGroupCursorJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingSchedulerLeaseJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxDeadLetterRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxGroupBarrierRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRetryStateRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxGroupCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.UuidBookingIdGenerator;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Production Booking Saga messaging worker (AUD-01, AUD-02, AUD-03, AUD-04, AUD-05, AUD-06,
 * AUD-14):
 *
 * <ul>
 *   <li>3-phase per-group cursor outbox relay (Short Tx #1 claim -> Outside-Tx SQS/Kafka send ->
 *       Short Tx #2 fence-token cursor advancement) preserving strict commit order per group
 *       without holding DB locks across broker I/O.
 *   <li>SQS FIFO batch consumer requesting {@code MESSAGE_GROUP_ID}, short-circuiting same-group
 *       tail messages on failure with visibility reset, and enforcing durable {@code
 *       inbox_group_barriers} prerequisite quarantine so dependent tail commands never execute
 *       after a poisoned prerequisite.
 *   <li>Fail-closed handling on unknown command types (never silently deleting unrecognized
 *       contracts) and explicit CV-21 {@code BookingTicketsUnavailableAfterClose} support.
 *   <li>Fenced, deadline-bounded scheduler leases for checkout expiry and cutoff-K sweepers.
 * </ul>
 */
public final class BookingMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(BookingMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration LEASE_DURATION = Duration.ofSeconds(15);
  private static final Duration OUTBOX_GROUP_LEASE = Duration.ofSeconds(20);
  private static final Duration KAFKA_RETENTION = Duration.ofDays(7);
  private static final int MAX_GROUPS_PER_POLL = 16;
  private static final int MAX_ROWS_PER_GROUP = 25;
  private static final int MAX_OUTBOX_ATTEMPTS = 20;
  private static final int MAX_INBOX_TRANSIENT_ATTEMPTS = 15;
  private static final String LEASE_CHECKOUT_EXPIRY = "booking-checkout-expiry";
  private static final String LEASE_CHECKIN_CLOSE_K = "booking-checkin-close-k";
  private static final String LEASE_KAFKA_PRUNE = "booking-kafka-outbox-prune";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final String holderId;
  private final SpringDataBookingOutboxRepository outboxRepository;
  private final SpringDataBookingOutboxGroupCursorRepository sqsCursorRepository;
  private final SpringDataBookingKafkaOutboxRepository kafkaOutboxRepository;
  private final SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepository;
  private final SpringDataBookingInboxGroupBarrierRepository groupBarrierRepository;
  private final SpringDataBookingInboxRetryStateRepository retryStateRepository;
  private final SpringDataBookingInboxDeadLetterRepository deadLetterRepository;
  private final SpringDataBookingSchedulerLeaseRepository leaseRepository;
  private final TransactionRunner transactions;
  private final MaterializeBookingHandler materializeHandler;
  private final ApplyPaymentOutcomeHandler paymentOutcomeHandler;
  private final HandleEntitlementResultHandler entitlementResultHandler;
  private final HandleOrganizerCancellationHandler organizerCancellationHandler;
  private final HandleRefundSettledHandler refundSettledHandler;
  private final SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler;
  private final SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler;
  private final java.util.Optional<BookingRepository> bookingRepository;
  private final java.util.Optional<BookingMessagingPort> bookingMessagingPort;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String repliesQueueName;
  private final String eventsTopic;
  private final String catalogBaseUrl;
  private final HttpClient httpClient =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
  private final ConcurrentHashMap<UUID, CachedCatalogTerms> catalogTermsCache =
      new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = new ScheduledThreadPoolExecutor(6);

  private record CachedCatalogTerms(
      UUID eventId,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant lastSellableAt,
      Instant expiresAt) {}

  private record ClaimedSqsGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<BookingOutboxJpaEntity> rows) {}

  private record ClaimedKafkaGroup(
      String groupKey,
      long lastPublishedSeq,
      long fenceToken,
      int attemptCount,
      List<BookingKafkaOutboxJpaEntity> rows) {}

  private enum InboundDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  private record InboundOutcome(
      InboundDisposition disposition, UUID messageId, String commandType, String reason) {}

  public BookingMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      String holderId,
      SpringDataBookingOutboxRepository outboxRepository,
      SpringDataBookingOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataBookingKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataBookingInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataBookingInboxRetryStateRepository retryStateRepository,
      SpringDataBookingInboxDeadLetterRepository deadLetterRepository,
      SpringDataBookingSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler,
      SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String repliesQueueName,
      String eventsTopic,
      String catalogBaseUrl) {
    this(
        enabled,
        kafkaRelayEnabled,
        holderId,
        outboxRepository,
        sqsCursorRepository,
        kafkaOutboxRepository,
        kafkaCursorRepository,
        groupBarrierRepository,
        retryStateRepository,
        deadLetterRepository,
        leaseRepository,
        transactions,
        materializeHandler,
        paymentOutcomeHandler,
        entitlementResultHandler,
        organizerCancellationHandler,
        refundSettledHandler,
        sweepExpiredCheckoutsHandler,
        sweepCheckInCloseExceptionsHandler,
        null,
        null,
        sqsClient,
        kafkaTemplate,
        objectMapper,
        clock,
        commandsQueueName,
        repliesQueueName,
        eventsTopic,
        catalogBaseUrl);
  }

  public BookingMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      String holderId,
      SpringDataBookingOutboxRepository outboxRepository,
      SpringDataBookingOutboxGroupCursorRepository sqsCursorRepository,
      SpringDataBookingKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataBookingInboxGroupBarrierRepository groupBarrierRepository,
      SpringDataBookingInboxRetryStateRepository retryStateRepository,
      SpringDataBookingInboxDeadLetterRepository deadLetterRepository,
      SpringDataBookingSchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler,
      SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler,
      BookingRepository bookingRepository,
      BookingMessagingPort bookingMessagingPort,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String repliesQueueName,
      String eventsTopic,
      String catalogBaseUrl) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.holderId =
        (holderId == null || holderId.isBlank())
            ? "booking-" + UuidBookingIdGenerator.nextUuidV7()
            : holderId.trim();
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sqsCursorRepository =
        Objects.requireNonNull(sqsCursorRepository, "sqsCursorRepository required");
    this.kafkaOutboxRepository =
        Objects.requireNonNull(kafkaOutboxRepository, "kafkaOutboxRepository required");
    this.kafkaCursorRepository =
        Objects.requireNonNull(kafkaCursorRepository, "kafkaCursorRepository required");
    this.groupBarrierRepository =
        Objects.requireNonNull(groupBarrierRepository, "groupBarrierRepository required");
    this.retryStateRepository =
        Objects.requireNonNull(retryStateRepository, "retryStateRepository required");
    this.deadLetterRepository =
        Objects.requireNonNull(deadLetterRepository, "deadLetterRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.materializeHandler =
        Objects.requireNonNull(materializeHandler, "materializeHandler required");
    this.paymentOutcomeHandler =
        Objects.requireNonNull(paymentOutcomeHandler, "paymentOutcomeHandler required");
    this.entitlementResultHandler =
        Objects.requireNonNull(entitlementResultHandler, "entitlementResultHandler required");
    this.organizerCancellationHandler =
        Objects.requireNonNull(
            organizerCancellationHandler, "organizerCancellationHandler required");
    this.refundSettledHandler =
        Objects.requireNonNull(refundSettledHandler, "refundSettledHandler required");
    this.sweepExpiredCheckoutsHandler =
        Objects.requireNonNull(
            sweepExpiredCheckoutsHandler, "sweepExpiredCheckoutsHandler required");
    this.sweepCheckInCloseExceptionsHandler =
        Objects.requireNonNull(
            sweepCheckInCloseExceptionsHandler, "sweepCheckInCloseExceptionsHandler required");
    this.bookingRepository = java.util.Optional.ofNullable(bookingRepository);
    this.bookingMessagingPort = java.util.Optional.ofNullable(bookingMessagingPort);
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
    this.catalogBaseUrl =
        (catalogBaseUrl == null || catalogBaseUrl.isBlank())
            ? null
            : catalogBaseUrl.trim().replaceAll("/+$", "");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutboxSafe, 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> pollQueueSafe(commandsQueueName), 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> pollQueueSafe(repliesQueueName), 400, 400, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::sweepExpiredCheckoutsSafe, 2_000, 5_000, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::sweepCheckInCloseSafe, 3_000, 10_000, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::pruneKafkaOutboxSafe, 60_000, 300_000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "BookingMessagingRuntimeWorker started holder={} (3-phase outbox + {} + {} + sweepers)",
        holderId,
        commandsQueueName,
        repliesQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  private void relayOutboxSafe() {
    try {
      relayOutbox();
    } catch (Throwable ex) {
      LOGGER.warn("Booking outbox relay cycle error: {}", ex.getMessage());
    }
  }

  private void pollQueueSafe(String queueName) {
    try {
      pollQueue(queueName);
    } catch (Throwable ex) {
      LOGGER.warn("Booking SQS poll cycle error queue={}: {}", queueName, ex.getMessage());
    }
  }

  private void sweepExpiredCheckoutsSafe() {
    try {
      if (tryAcquireOrRenewLease(LEASE_CHECKOUT_EXPIRY).isPresent()) {
        var res = sweepExpiredCheckoutsHandler.handle(new SweepExpiredCheckoutsCommand(200));
        if (res.sweptCount() > 0) {
          LOGGER.info("Swept {} expired unpaid bookings to payment gate closure", res.sweptCount());
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Booking checkout expiry sweeper error: {}", ex.getMessage());
    }
  }

  private void sweepCheckInCloseSafe() {
    try {
      if (tryAcquireOrRenewLease(LEASE_CHECKIN_CLOSE_K).isPresent()) {
        var res =
            sweepCheckInCloseExceptionsHandler.handle(new SweepCheckInCloseExceptionsCommand(200));
        if (res.refundedCount() > 0) {
          LOGGER.info(
              "Triggered {} CV-21 exceptional refunds past check-in close K", res.refundedCount());
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Booking check-in close K sweeper error: {}", ex.getMessage());
    }
  }

  private void pruneKafkaOutboxSafe() {
    try {
      if (tryAcquireOrRenewLease(LEASE_KAFKA_PRUNE).isPresent()) {
        Instant cutoff = clock.instant().minus(KAFKA_RETENTION);
        int deleted =
            transactions.execute(
                () ->
                    kafkaRelayEnabled
                        ? kafkaOutboxRepository.pruneRelayedBefore(cutoff)
                        : kafkaOutboxRepository.pruneCdcBefore(cutoff));
        if (deleted > 0) {
          LOGGER.info("Pruned {} expired booking kafka_outbox_events rows", deleted);
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Booking kafka_outbox_events retention prune error: {}", ex.getMessage());
    }
  }

  /**
   * 3-phase multi-replica-safe outbox relay (AUD-01):
   *
   * <ol>
   *   <li>Short Tx #1 claims ready per-group cursors and reads their contiguous pending rows, then
   *       commits immediately (releasing DB locks before any broker RPC).
   *   <li>Outside Tx dispatches messages per group in strict {@code group_sequence} order, stopping
   *       immediately on the first failure in a group.
   *   <li>Short Tx #2 advances {@code last_published_seq} guarded by {@code fence_token}.
   * </ol>
   */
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
              List<BookingOutboxGroupCursorJpaEntity> cursors =
                  sqsCursorRepository.claimReadyGroups(
                      holderId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedSqsGroup> groups = new ArrayList<>(cursors.size());
              for (BookingOutboxGroupCursorJpaEntity cursor : cursors) {
                List<BookingOutboxJpaEntity> rows =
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
      for (BookingOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Outbox group_sequence gap detected expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body = buildEnvelopeJson(row);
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
          LOGGER.warn(
              "Booking SQS outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              ex.getMessage());
          failureMessage = ex.getMessage();
          break;
        }
      }
      final long finalAcked = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.execute(
          () -> {
            if (finalAcked > group.lastPublishedSeq()) {
              outboxRepository.markPublishedUpTo(group.groupKey(), finalAcked, finishNow);
            }
            if (finalError == null) {
              sqsCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAcked, finishNow);
            } else {
              long backoffSec = Math.min(60L, 1L << Math.min(6, group.attemptCount() + 1));
              sqsCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAcked,
                  finishNow.plusSeconds(backoffSec),
                  finalError,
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
              List<BookingKafkaOutboxCursorJpaEntity> cursors =
                  kafkaCursorRepository.claimReadyGroups(
                      holderId, claimNow, claimNow.plus(OUTBOX_GROUP_LEASE), MAX_GROUPS_PER_POLL);
              List<ClaimedKafkaGroup> groups = new ArrayList<>(cursors.size());
              for (BookingKafkaOutboxCursorJpaEntity cursor : cursors) {
                List<BookingKafkaOutboxJpaEntity> rows =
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
      for (BookingKafkaOutboxJpaEntity row : group.rows()) {
        if (row.getGroupSequence() != expectedSeq) {
          failureMessage =
              "Kafka outbox group_sequence gap expected="
                  + expectedSeq
                  + " actual="
                  + row.getGroupSequence();
          break;
        }
        try {
          String body = buildKafkaEnvelopeJson(row);
          String targetTopic =
              (row.getTopic() == null || row.getTopic().isBlank()) ? eventsTopic : row.getTopic();
          kafkaTemplate
              .send(targetTopic, row.getPartitionKey(), body)
              .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
          ackedSeq = row.getGroupSequence();
          expectedSeq++;
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          failureMessage = "Interrupted sending Kafka outbox";
          break;
        } catch (JsonProcessingException
            | ExecutionException
            | TimeoutException
            | RuntimeException ex) {
          LOGGER.warn(
              "Booking Kafka outbox relay error group={} id={} seq={}: {}",
              group.groupKey(),
              row.getId(),
              row.getGroupSequence(),
              ex.getMessage());
          failureMessage = ex.getMessage();
          break;
        }
      }
      final long finalAcked = ackedSeq;
      final String finalError = failureMessage;
      Instant finishNow = clock.instant();
      transactions.execute(
          () -> {
            if (finalAcked > group.lastPublishedSeq()) {
              kafkaOutboxRepository.markPublishedUpTo(group.groupKey(), finalAcked, finishNow);
            }
            if (finalError == null) {
              kafkaCursorRepository.completeGroupBatch(
                  group.groupKey(), group.fenceToken(), finalAcked, finishNow);
            } else {
              long backoffSec = Math.min(60L, 1L << Math.min(6, group.attemptCount() + 1));
              kafkaCursorRepository.recordGroupFailure(
                  group.groupKey(),
                  group.fenceToken(),
                  finalAcked,
                  finishNow.plusSeconds(backoffSec),
                  finalError,
                  MAX_OUTBOX_ATTEMPTS);
            }
            return null;
          });
    }
  }

  public void pollQueue(String queueName) {
    try {
      String qUrl = queueUrl(queueName);
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(qUrl)
                      .messageSystemAttributeNames(
                          MessageSystemAttributeName.MESSAGE_GROUP_ID,
                          MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                      .maxNumberOfMessages(10)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      Set<String> failedGroups = new HashSet<>();
      for (Message msg : messages) {
        String groupId = resolveGroupId(msg);
        if (failedGroups.contains(groupId)) {
          resetMessageVisibilitySafe(qUrl, msg.receiptHandle(), 0);
          continue;
        }
        if (isGroupQuarantined(groupId)) {
          stageDependentDeadLetter(queueName, groupId, msg);
          deleteMessage(qUrl, msg.receiptHandle());
          continue;
        }

        InboundOutcome outcome = handleInbound(msg.messageId(), msg.body());
        if (outcome.disposition() == InboundDisposition.SUCCEEDED) {
          deleteMessage(qUrl, msg.receiptHandle());
        } else if (outcome.disposition() == InboundDisposition.PERMANENT_POISON) {
          quarantineGroupAndDeadLetter(
              queueName,
              groupId,
              outcome.messageId(),
              outcome.commandType(),
              msg.body(),
              outcome.reason());
          deleteMessage(qUrl, msg.receiptHandle());
        } else {
          int attempts =
              recordTransientRetryAttempt(outcome.messageId(), groupId, outcome.reason());
          if (attempts >= MAX_INBOX_TRANSIENT_ATTEMPTS) {
            quarantineGroupAndDeadLetter(
                queueName,
                groupId,
                outcome.messageId(),
                outcome.commandType(),
                msg.body(),
                "EXCEEDED_MAX_ATTEMPTS(" + attempts + "): " + outcome.reason());
            deleteMessage(qUrl, msg.receiptHandle());
          } else {
            failedGroups.add(groupId);
            int backoffSeconds = (int) Math.min(60L, 1L << Math.min(6, attempts));
            resetMessageVisibilitySafe(qUrl, msg.receiptHandle(), backoffSeconds);
          }
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Booking SQS poll error queue={}: {}", queueName, ex.getMessage());
    }
  }

  private InboundOutcome handleInbound(String sqsMessageId, String body) {
    UUID msgId =
        UUID.nameUUIDFromBytes(
            ((sqsMessageId != null && !sqsMessageId.isBlank()) ? sqsMessageId : body)
                .getBytes(StandardCharsets.UTF_8));
    String type = "UNKNOWN";
    try {
      JsonNode root = objectMapper.readTree(body);
      type =
          root.path("commandType")
              .asText(root.path("eventType").asText(root.path("replyType").asText("")));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      msgId =
          parseUuidOrDerived(
              root.path("eventId").asText(root.path("messageId").asText("")),
              (sqsMessageId != null && !sqsMessageId.isBlank()) ? sqsMessageId : body);
      UUID opId =
          parseUuidOrDerived(
              root.path("operationId").asText(""),
              (sqsMessageId != null && !sqsMessageId.isBlank()) ? sqsMessageId + ":op" : body);

      switch (type) {
        case "MaterializeBooking", "ReservationHeld" -> {
          materializeHandler.handle(parseMaterializeCommand(msgId, opId, payload));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        case "PaymentOutcomeReported" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String outcomeType = payload.path("outcomeType").asText();
          UUID releaseAuthId =
              payload.hasNonNull("releaseAuthorizationId")
                      && !payload.get("releaseAuthorizationId").asText().isBlank()
                  ? UUID.fromString(payload.get("releaseAuthorizationId").asText())
                  : null;
          String detail = payload.path("detail").asText("");
          paymentOutcomeHandler.handle(
              new ApplyPaymentOutcomeCommand(
                  bookingId, msgId, opId, outcomeType, releaseAuthId, detail));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        case "BookingTicketsAvailable",
            "BookingEntitlementBlocked",
            "BookingCancellationRejected",
            "BookingTicketsUnavailableAfterClose",
            "EntitlementResult" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String defaultResultType =
              switch (type) {
                case "BookingTicketsAvailable" -> "AVAILABLE";
                case "BookingCancellationRejected" -> "CANCELLATION_REJECTED";
                case "BookingTicketsUnavailableAfterClose" -> "UNAVAILABLE_AFTER_CLOSE";
                default -> "BLOCKED";
              };
          String resultType = payload.path("resultType").asText(defaultResultType);
          if (resultType.isBlank()) {
            resultType = defaultResultType;
          }
          Instant verifiedAt =
              payload.hasNonNull("availableVerifiedAt")
                      && !payload.get("availableVerifiedAt").asText().isBlank()
                  ? Instant.parse(payload.get("availableVerifiedAt").asText())
                  : null;
          String reason = payload.path("reason").asText("");
          entitlementResultHandler.handle(
              new HandleEntitlementResultCommand(
                  bookingId, msgId, opId, resultType, verifiedAt, reason));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        case "UpdatePerformanceDeadlines" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          Instant lastSellableAt =
              payload.hasNonNull("lastSellableAt")
                      && !payload.get("lastSellableAt").asText().isBlank()
                  ? Instant.parse(payload.get("lastSellableAt").asText())
                  : null;
          Instant checkInClosesAt =
              payload.hasNonNull("checkInClosesAt")
                      && !payload.get("checkInClosesAt").asText().isBlank()
                  ? Instant.parse(payload.get("checkInClosesAt").asText())
                  : null;
          Boolean cancellationEnabled =
              payload.hasNonNull("cancellationEnabled")
                  ? payload.get("cancellationEnabled").asBoolean()
                  : null;
          Instant cancellationDeadline =
              payload.hasNonNull("cancellationDeadline")
                      && !payload.get("cancellationDeadline").asText().isBlank()
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : null;
          Instant now = clock.instant();
          final UUID finalMsgId = msgId;
          transactions.execute(
              () -> {
                if (bookingMessagingPort.isPresent()
                    && !bookingMessagingPort
                        .get()
                        .recordInboxOnce(
                            finalMsgId,
                            "event-catalog-service",
                            opId,
                            "UpdatePerformanceDeadlines",
                            now)) {
                  return null;
                }
                bookingRepository.ifPresent(
                    repo ->
                        repo.updateActivePerformanceDeadlines(
                            perfId,
                            lastSellableAt,
                            checkInClosesAt,
                            cancellationEnabled,
                            cancellationDeadline,
                            now));
                return null;
              });
          catalogTermsCache.remove(perfId);
          sendCatalogRescheduleAck(perfId, opId);
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        case "RefundSettled" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String ref = payload.path("providerRefundReference").asText("refund-confirmed");
          refundSettledHandler.handle(new HandleRefundSettledCommand(bookingId, msgId, opId, ref));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        case "StartOrganizerCancellationRefunds", "HandleOrganizerCancellation" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED_PERFORMANCE");
          organizerCancellationHandler.handle(
              new HandleOrganizerCancellationCommand(perfId, msgId, opId, reason));
          return new InboundOutcome(InboundDisposition.SUCCEEDED, msgId, type, "");
        }
        default -> {
          String reason = "Unrecognized booking command/event type: " + type;
          LOGGER.error("{} (failing closed -> quarantining group)", reason);
          return new InboundOutcome(InboundDisposition.PERMANENT_POISON, msgId, type, reason);
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.error("Malformed booking inbound message type={}: {}", type, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.PERMANENT_POISON,
          msgId,
          type,
          "Malformed payload: " + ex.getMessage());
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient booking inbound error type={} (will retry): {}", type, ex.getMessage());
      return new InboundOutcome(
          InboundDisposition.TRANSIENT_FAILURE, msgId, type, String.valueOf(ex.getMessage()));
    }
  }

  private boolean isGroupQuarantined(String groupId) {
    Boolean quarantined =
        transactions.execute(() -> groupBarrierRepository.isGroupQuarantined(groupId));
    return Boolean.TRUE.equals(quarantined);
  }

  private int recordTransientRetryAttempt(UUID messageId, String groupId, String reason) {
    Integer count =
        transactions.execute(
            () ->
                retryStateRepository.incrementAttempt(
                    messageId, groupId, reason == null ? "" : reason, clock.instant()));
    return count == null ? 1 : count;
  }

  private void quarantineGroupAndDeadLetter(
      String queueName,
      String groupId,
      UUID messageId,
      String commandType,
      String payloadJson,
      String reason) {
    Instant now = clock.instant();
    UUID deadLetterId = UuidBookingIdGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          groupBarrierRepository.quarantineGroup(groupId, messageId, commandType, reason, now);
          deadLetterRepository.saveAndFlush(
              new BookingInboxDeadLetterJpaEntity(
                  deadLetterId, messageId, groupId, commandType, payloadJson, reason, now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, messageId, payloadJson);
  }

  private void stageDependentDeadLetter(String queueName, String groupId, Message msg) {
    Instant now = clock.instant();
    String commandType = "DEPENDENT_ON_QUARANTINED_GROUP";
    UUID msgId =
        UUID.nameUUIDFromBytes(
            (msg.messageId() != null ? msg.messageId() : msg.body())
                .getBytes(StandardCharsets.UTF_8));
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      commandType =
          root.path("commandType")
              .asText(root.path("eventType").asText("DEPENDENT_ON_QUARANTINED_GROUP"));
      msgId =
          parseUuidOrDerived(
              root.path("eventId").asText(root.path("messageId").asText("")),
              msg.messageId() != null ? msg.messageId() : msg.body());
    } catch (JsonProcessingException ignored) {
      LOGGER.debug(
          "Could not parse dependent dead-letter payload for group={}: {}",
          groupId,
          ignored.getMessage());
    }
    final UUID finalMsgId = msgId;
    final String finalCommandType = commandType;
    UUID deadLetterId = UuidBookingIdGenerator.nextUuidV7();
    transactions.execute(
        () -> {
          deadLetterRepository.saveAndFlush(
              new BookingInboxDeadLetterJpaEntity(
                  deadLetterId,
                  finalMsgId,
                  groupId,
                  finalCommandType,
                  msg.body(),
                  "PREREQUISITE_GROUP_QUARANTINED",
                  now));
          return null;
        });
    forwardToDlqBestEffort(queueName, groupId, finalMsgId, msg.body());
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
      LOGGER.warn(
          "Could not forward dead-letter copy to {} group={} msg={}: {}",
          dlqName,
          groupId,
          messageId,
          ex.getMessage());
    }
  }

  private void deleteMessage(String qUrl, String receiptHandle) {
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(qUrl).receiptHandle(receiptHandle).build());
  }

  private void resetMessageVisibilitySafe(String qUrl, String receiptHandle, int seconds) {
    try {
      sqsClient.changeMessageVisibility(
          ChangeMessageVisibilityRequest.builder()
              .queueUrl(qUrl)
              .receiptHandle(receiptHandle)
              .visibilityTimeout(seconds)
              .build());
    } catch (RuntimeException ex) {
      LOGGER.debug("Visibility reset skipped: {}", ex.getMessage());
    }
  }

  private static String resolveGroupId(Message msg) {
    if (msg.attributes() != null) {
      String attr = msg.attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID);
      if (attr != null && !attr.isBlank()) {
        return attr;
      }
    }
    if (msg.attributesAsStrings() != null) {
      String attr = msg.attributesAsStrings().get("MessageGroupId");
      if (attr != null && !attr.isBlank()) {
        return attr;
      }
    }
    return "default-group";
  }

  private String buildEnvelopeJson(BookingOutboxJpaEntity row) throws JsonProcessingException {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("eventId", row.getId().toString());
    env.put("messageId", row.getId().toString());
    env.put("commandType", row.getEventType());
    env.put("eventType", row.getEventType());
    env.put("aggregateId", row.getAggregateId().toString());
    env.put("aggregateVersion", row.getAggregateVersion());
    env.put("sequence", row.getGroupSequence());
    env.put("producer", "booking-service");
    env.put("occurredAt", row.getOccurredAt().toString());
    env.put(
        "operationId",
        row.getOperationId() != null ? row.getOperationId().toString() : row.getId().toString());
    env.put(
        "correlationId",
        row.getCorrelationId() != null
            ? row.getCorrelationId().toString()
            : (row.getOperationId() != null
                ? row.getOperationId().toString()
                : row.getId().toString()));
    env.put("payload", objectMapper.readTree(row.getPayloadJson()));
    return objectMapper.writeValueAsString(env);
  }

  private String buildKafkaEnvelopeJson(BookingKafkaOutboxJpaEntity row)
      throws JsonProcessingException {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("eventId", row.getId().toString());
    env.put("messageId", row.getId().toString());
    env.put("eventType", row.getEventType());
    env.put("aggregateId", row.getAggregateId().toString());
    env.put("aggregateVersion", row.getAggregateVersion());
    env.put("sequence", row.getGroupSequence());
    env.put("producer", "booking-service");
    env.put("occurredAt", row.getOccurredAt().toString());
    env.put(
        "operationId",
        row.getOperationId() != null ? row.getOperationId().toString() : row.getId().toString());
    env.put("payload", objectMapper.readTree(row.getPayloadJson()));
    return objectMapper.writeValueAsString(env);
  }

  private MaterializeBookingCommand parseMaterializeCommand(
      UUID msgId, UUID opId, JsonNode payload) {
    UUID resId = UUID.fromString(payload.path("reservationId").asText());
    UUID customerId = UUID.fromString(payload.path("customerId").asText());
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    boolean needsCatalogTerms =
        !payload.has("cancellationEnabled")
            || !payload.hasNonNull("eventId")
            || !payload.hasNonNull("checkInClosesAt")
            || !payload.hasNonNull("lastSellableAt");
    CachedCatalogTerms catalogTerms = needsCatalogTerms ? fetchCatalogTerms(perfId) : null;

    UUID eventId =
        payload.hasNonNull("eventId")
            ? UUID.fromString(payload.get("eventId").asText())
            : (catalogTerms != null ? catalogTerms.eventId() : null);
    if (eventId == null) {
      throw new IllegalStateException(
          "Authoritative eventId unavailable from catalog for performance " + perfId);
    }
    UUID campId = UUID.fromString(payload.path("campaignId").asText());

    String topCurrency = payload.path("currency").asText("");
    List<BookingLine> lines = new ArrayList<>();
    JsonNode linesNode = payload.path("lines");
    if (linesNode.isArray() && !linesNode.isEmpty()) {
      int idx = 0;
      for (JsonNode l : linesNode) {
        UUID offerId = UUID.fromString(l.path("offerId").asText());
        UUID catId = UUID.fromString(l.path("categoryId").asText());
        int qty = l.path("quantity").asInt(0);
        long unitPrice =
            l.hasNonNull("unitPriceMinorUnits")
                ? l.get("unitPriceMinorUnits").asLong(-1L)
                : l.path("unitPriceMinor").asLong(-1L);
        String lineCurrency = l.path("currency").asText(topCurrency);
        if (qty <= 0 || unitPrice < 0L || lineCurrency.isBlank()) {
          throw new IllegalArgumentException(
              "Reservation line missing authoritative price/currency/quantity: " + l);
        }
        lines.add(new BookingLine(idx++, offerId, catId, qty, unitPrice, lineCurrency));
      }
    } else {
      UUID offerId = UUID.fromString(payload.path("offerId").asText());
      UUID catId = UUID.fromString(payload.path("categoryId").asText());
      int qty = payload.path("quantity").asInt(0);
      long unitPrice =
          payload.hasNonNull("unitPriceMinor")
              ? payload.get("unitPriceMinor").asLong(-1L)
              : payload.path("priceMinorUnits").asLong(-1L);
      if (qty <= 0 || unitPrice < 0L || topCurrency.isBlank()) {
        throw new IllegalArgumentException(
            "MaterializeBooking payload missing authoritative unitPrice/currency/quantity");
      }
      lines.add(new BookingLine(0, offerId, catId, qty, unitPrice, topCurrency));
    }

    Instant checkoutDeadline;
    if (payload.hasNonNull("checkoutDeadline")) {
      checkoutDeadline = Instant.parse(payload.get("checkoutDeadline").asText());
    } else if (payload.hasNonNull("expiresAt")) {
      checkoutDeadline = Instant.parse(payload.get("expiresAt").asText());
    } else {
      throw new IllegalArgumentException(
          "MaterializeBooking payload missing authoritative checkoutDeadline/expiresAt");
    }

    if (!payload.has("cancellationEnabled") && catalogTerms == null) {
      throw new IllegalStateException(
          "Authoritative cancellation policy unavailable from catalog for performance " + perfId);
    }
    boolean cancelEnabled =
        payload.has("cancellationEnabled")
            ? payload.path("cancellationEnabled").asBoolean(false)
            : catalogTerms.cancellationEnabled();
    Instant cancelDeadline =
        payload.hasNonNull("cancellationDeadline")
            ? Instant.parse(payload.get("cancellationDeadline").asText())
            : (catalogTerms != null ? catalogTerms.cancellationDeadline() : null);
    Instant checkInClosesAt =
        payload.hasNonNull("checkInClosesAt")
            ? Instant.parse(payload.get("checkInClosesAt").asText())
            : (catalogTerms != null ? catalogTerms.checkInClosesAt() : null);
    if (checkInClosesAt == null) {
      throw new IllegalStateException(
          "Authoritative checkInClosesAt unavailable from catalog for performance " + perfId);
    }
    Instant lastSellableAt =
        payload.hasNonNull("lastSellableAt")
            ? Instant.parse(payload.get("lastSellableAt").asText())
            : (catalogTerms != null ? catalogTerms.lastSellableAt() : null);

    BookingLine first = lines.getFirst();
    return new MaterializeBookingCommand(
        msgId,
        opId,
        resId,
        customerId,
        eventId,
        perfId,
        campId,
        first.offerId(),
        first.categoryId(),
        first.quantity(),
        first.unitPriceMinor(),
        first.currency(),
        checkoutDeadline,
        cancelEnabled,
        cancelDeadline,
        checkInClosesAt,
        lastSellableAt,
        lines);
  }

  private void sendCatalogRescheduleAck(UUID perfId, UUID opId) throws JsonProcessingException {
    Map<String, Object> ack = new LinkedHashMap<>();
    ack.put("replyType", "RescheduleBarrierAck");
    ack.put("aggregateId", perfId.toString());
    ack.put("participant", "BOOKING");
    ack.put("operationId", opId.toString());
    sqsClient.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(queueUrl("catalog-replies.fifo"))
            .messageGroupId(perfId.toString())
            .messageDeduplicationId("resched-ack-bk-" + perfId + "-" + opId)
            .messageBody(objectMapper.writeValueAsString(ack))
            .build());
  }

  private CachedCatalogTerms fetchCatalogTerms(UUID performanceId) {
    if (catalogBaseUrl == null) {
      return null;
    }
    Instant now = clock.instant();
    CachedCatalogTerms cached = catalogTermsCache.get(performanceId);
    if (cached != null && cached.expiresAt().isAfter(now)) {
      return cached;
    }
    try {
      HttpRequest req =
          HttpRequest.newBuilder()
              .uri(URI.create(catalogBaseUrl + "/api/v1/performances/" + performanceId))
              .timeout(Duration.ofSeconds(3))
              .GET()
              .build();
      HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
      if (resp.statusCode() != 200) {
        LOGGER.warn(
            "Catalog terms lookup HTTP {} for performance {}", resp.statusCode(), performanceId);
        return null;
      }
      JsonNode perf = objectMapper.readTree(resp.body()).path("performance");
      if (!perf.isObject()) {
        return null;
      }
      UUID evId =
          perf.hasNonNull("eventId") && !perf.get("eventId").asText().isBlank()
              ? UUID.fromString(perf.get("eventId").asText())
              : null;
      boolean cancelEnabled = perf.path("cancellationEnabled").asBoolean(false);
      Instant cancelDeadline =
          perf.hasNonNull("cancellationDeadline")
                  && !perf.get("cancellationDeadline").asText().isBlank()
              ? Instant.parse(perf.get("cancellationDeadline").asText())
              : null;
      Instant checkInClosesAt =
          perf.hasNonNull("checkInClosesAt") && !perf.get("checkInClosesAt").asText().isBlank()
              ? Instant.parse(perf.get("checkInClosesAt").asText())
              : null;
      Instant lastSellableAt =
          perf.hasNonNull("lastSellableAt") && !perf.get("lastSellableAt").asText().isBlank()
              ? Instant.parse(perf.get("lastSellableAt").asText())
              : null;
      CachedCatalogTerms fresh =
          new CachedCatalogTerms(
              evId,
              cancelEnabled,
              cancelDeadline,
              checkInClosesAt,
              lastSellableAt,
              now.plusSeconds(60L));
      if (catalogTermsCache.size() > 1024) {
        catalogTermsCache.clear();
      }
      catalogTermsCache.put(performanceId, fresh);
      return fresh;
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return null;
    } catch (IOException | IllegalArgumentException ex) {
      LOGGER.warn(
          "Catalog terms lookup failed for performance {}: {}", performanceId, ex.getMessage());
      return null;
    }
  }

  private OptionalLong tryAcquireOrRenewLease(String leaseKey) {
    return transactions.execute(
        () -> {
          Instant now = clock.instant();
          Instant until = now.plus(LEASE_DURATION);
          var existing = leaseRepository.findByLeaseKeyForUpdate(leaseKey);
          if (existing.isEmpty()) {
            BookingSchedulerLeaseJpaEntity created =
                new BookingSchedulerLeaseJpaEntity(leaseKey, holderId, until, 1L);
            leaseRepository.saveAndFlush(created);
            return OptionalLong.of(created.getFenceEpoch());
          }
          BookingSchedulerLeaseJpaEntity lease = existing.get();
          if (holderId.equals(lease.getHolderId()) || !lease.getLeaseUntil().isAfter(now)) {
            lease.setHolderId(holderId);
            lease.setLeaseUntil(until);
            long epoch = lease.advanceFenceEpoch();
            leaseRepository.saveAndFlush(lease);
            return OptionalLong.of(epoch);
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
