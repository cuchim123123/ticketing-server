package ticketing.payment.modules.payment.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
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
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseCommand;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateCommand;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateResult;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionCommand;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptCommand;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundCommand;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentAttemptJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentOutboxJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSessionJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

/**
 * Production Payment Integration runtime worker: transactional outbox relay (SQS FIFO + Kafka),
 * {@code payment-commands.fifo} consumer (PreparePaymentSession, ClosePaymentInitiation +
 * SafeRelease, RequestFullRefund, ClosePerformancePaymentGate cancellation barrier), and periodic
 * UNKNOWN-attempt reconciler.
 */
public final class PaymentMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(PaymentMessagingRuntimeWorker.class);

  private final boolean enabled;
  private final SpringDataPaymentOutboxRepository outboxRepository;
  private final SpringDataPaymentSessionRepository sessionRepository;
  private final SpringDataPaymentAttemptRepository attemptRepository;
  private final TransactionRunner transactions;
  private final PrepareSessionHandler prepareSessionHandler;
  private final CloseInitiationGateHandler closeGateHandler;
  private final AuthorizeSafeReleaseHandler safeReleaseHandler;
  private final RequestRefundHandler requestRefundHandler;
  private final ReconcileAttemptHandler reconcileAttemptHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public PaymentMessagingRuntimeWorker(
      boolean enabled,
      SpringDataPaymentOutboxRepository outboxRepository,
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      TransactionRunner transactions,
      PrepareSessionHandler prepareSessionHandler,
      CloseInitiationGateHandler closeGateHandler,
      AuthorizeSafeReleaseHandler safeReleaseHandler,
      RequestRefundHandler requestRefundHandler,
      ReconcileAttemptHandler reconcileAttemptHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.sessionRepository =
        Objects.requireNonNull(sessionRepository, "sessionRepository required");
    this.attemptRepository =
        Objects.requireNonNull(attemptRepository, "attemptRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.prepareSessionHandler =
        Objects.requireNonNull(prepareSessionHandler, "prepareSessionHandler required");
    this.closeGateHandler = Objects.requireNonNull(closeGateHandler, "closeGateHandler required");
    this.safeReleaseHandler =
        Objects.requireNonNull(safeReleaseHandler, "safeReleaseHandler required");
    this.requestRefundHandler =
        Objects.requireNonNull(requestRefundHandler, "requestRefundHandler required");
    this.reconcileAttemptHandler =
        Objects.requireNonNull(reconcileAttemptHandler, "reconcileAttemptHandler required");
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.catalogRepliesQueueName =
        Objects.requireNonNull(catalogRepliesQueueName, "catalogRepliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutbox, 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollCommands, 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        this::reconcileUnknownAttempts, 5000, 5000, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "PaymentMessagingRuntimeWorker started (outbox + {} + reconciler)", commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    List<PaymentOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (PaymentOutboxJpaEntity row : pending) {
      try {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("eventId", row.getId().toString());
        env.put("commandType", row.getEventType());
        env.put("eventType", row.getEventType());
        env.put("aggregateId", row.getAggregateId().toString());
        env.put(
            "operationId",
            row.getOperationId() != null
                ? row.getOperationId().toString()
                : row.getId().toString());
        env.put("payload", objectMapper.readTree(row.getPayloadJson()));
        String body = objectMapper.writeValueAsString(env);

        if ("SQS".equalsIgnoreCase(row.getDestinationType())) {
          String queue = normalizeFifoQueue(row.getTopicOrQueue());
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(queue))
                  .messageGroupId(row.getPartitionOrGroupKey())
                  .messageDeduplicationId(row.getId().toString())
                  .messageBody(body)
                  .build());
        } else {
          kafkaTemplate.send(eventsTopic, row.getPartitionOrGroupKey(), body);
        }
        transactions.execute(
            () -> {
              row.markPublished(clock.instant());
              outboxRepository.save(row);
              return null;
            });
      } catch (JsonProcessingException | RuntimeException ex) {
        LOGGER.warn("Payment outbox relay error id={}: {}", row.getId(), ex.getMessage());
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
                      .maxNumberOfMessages(5)
                      .waitTimeSeconds(1)
                      .build())
              .messages();
      for (Message msg : messages) {
        if (handleCommand(msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Payment commands poll error: {}", ex.getMessage());
    }
  }

  public void reconcileUnknownAttempts() {
    try {
      List<PaymentAttemptJpaEntity> unresolved =
          transactions.execute(() -> attemptRepository.findByStatusIn(List.of("UNKNOWN")));
      for (PaymentAttemptJpaEntity att : unresolved) {
        PaymentSessionJpaEntity sess =
            transactions.execute(
                () -> sessionRepository.findById(att.getPaymentSessionId()).orElse(null));
        if (sess == null) {
          continue;
        }
        boolean attemptCancel = "CLOSED".equals(sess.getInitiationGateStatus());
        try {
          reconcileAttemptHandler.handle(
              new ReconcileAttemptCommand(sess.getBookingId(), att.getId(), attemptCancel));
          if (attemptCancel) {
            safeReleaseHandler.handle(
                new AuthorizeSafeReleaseCommand(sess.getBookingId(), "RECONCILED_NON_COLLECTIBLE"));
          }
        } catch (RuntimeException ex) {
          LOGGER.debug(
              "Reconciliation attempt deferred booking={} attempt={}: {}",
              sess.getBookingId(),
              att.getId(),
              ex.getMessage());
        }
      }
    } catch (RuntimeException ex) {
      LOGGER.warn("Payment reconciliation cycle error: {}", ex.getMessage());
    }
  }

  private boolean handleCommand(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String opId = root.path("operationId").asText(UUID.randomUUID().toString());

      switch (type) {
        case "PreparePaymentSession" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          UUID perfId =
              payload.hasNonNull("performanceId")
                  ? UUID.fromString(payload.get("performanceId").asText())
                  : bookingId;
          UUID customerId = UUID.fromString(payload.path("customerId").asText());
          long amount =
              payload.hasNonNull("amountMinorUnits")
                  ? payload.get("amountMinorUnits").asLong()
                  : payload.path("amountMinor").asLong(100_000L);
          String currency = payload.path("currency").asText("VND");
          prepareSessionHandler.handle(
              new PrepareSessionCommand(bookingId, perfId, customerId, amount, currency));
          return true;
        }
        case "ClosePaymentInitiation" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String reason = payload.path("reason").asText("HOLD_EXPIRED_OR_WITHDRAWN");
          CloseInitiationGateResult res =
              closeGateHandler.handle(new CloseInitiationGateCommand(bookingId, reason));
          if (res.safeForUnpaidRelease()) {
            safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
          }
          return true;
        }
        case "AuthorizeSafeRelease" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String reason = payload.path("reason").asText("SAFE_UNPAID_RELEASE");
          safeReleaseHandler.handle(new AuthorizeSafeReleaseCommand(bookingId, reason));
          return true;
        }
        case "RequestFullRefund" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          long amount =
              payload.hasNonNull("amountMinorUnits")
                  ? payload.get("amountMinorUnits").asLong()
                  : payload.path("amountMinor").asLong();
          String currency = payload.path("currency").asText("VND");
          String reason = payload.path("reason").asText("BOOKING_CANCELLED_REFUND");
          requestRefundHandler.handle(
              new RequestRefundCommand(bookingId, amount, currency, "refund-" + bookingId, reason));
          return true;
        }
        case "ClosePerformancePaymentGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED_PERFORMANCE");
          List<PaymentSessionJpaEntity> sessions =
              transactions.execute(() -> sessionRepository.findByPerformanceId(perfId));
          for (PaymentSessionJpaEntity sess : sessions) {
            try {
              CloseInitiationGateResult res =
                  closeGateHandler.handle(
                      new CloseInitiationGateCommand(sess.getBookingId(), reason));
              if (res.safeForUnpaidRelease()) {
                safeReleaseHandler.handle(
                    new AuthorizeSafeReleaseCommand(sess.getBookingId(), reason));
              }
            } catch (RuntimeException ex) {
              LOGGER.warn(
                  "Error closing payment gate for booking {}: {}",
                  sess.getBookingId(),
                  ex.getMessage());
            }
          }
          Map<String, Object> ack = new LinkedHashMap<>();
          ack.put("replyType", "CancellationBarrierAck");
          ack.put("aggregateId", perfId.toString());
          ack.put("participant", "PAYMENT");
          ack.put("operationId", opId);
          ack.put("sealedReservationCount", 0);
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(catalogRepliesQueueName))
                  .messageGroupId(perfId.toString())
                  .messageDeduplicationId("cancel-ack-pay-" + perfId + "-" + opId)
                  .messageBody(objectMapper.writeValueAsString(ack))
                  .build());
          return true;
        }
        default -> {
          LOGGER.debug("Ignoring unrecognized payment commandType={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException | SdkException ex) {
      LOGGER.warn("Payment command handling error: {}", ex.getMessage());
      return true;
    } catch (RuntimeException ex) {
      LOGGER.warn("Payment handler error: {}", ex.getMessage());
      return true;
    }
  }

  private String queueUrl(String queueName) {
    return sqsClient
        .getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build())
        .queueUrl();
  }

  private static String normalizeFifoQueue(String raw) {
    if (raw != null && raw.endsWith(".fifo")) {
      String prefix = raw.substring(0, raw.length() - 5).replace('.', '-');
      return prefix + ".fifo";
    }
    return raw;
  }
}
