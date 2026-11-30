package ticketing.booking.modules.booking.infrastructure.messaging;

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
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Production Booking Saga worker: relays transactional outbox to SQS FIFO & Kafka, and consumes
 * {@code booking-commands.fifo} and {@code booking-replies.fifo} driving end-to-end automated
 * materialization, payment outcomes, entitlement availability/blocking, organizer cancellations,
 * and refund settlement.
 */
public final class BookingMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(BookingMessagingRuntimeWorker.class);

  private final boolean enabled;
  private final SpringDataBookingOutboxRepository outboxRepository;
  private final TransactionRunner transactions;
  private final MaterializeBookingHandler materializeHandler;
  private final ApplyPaymentOutcomeHandler paymentOutcomeHandler;
  private final HandleEntitlementResultHandler entitlementResultHandler;
  private final HandleOrganizerCancellationHandler organizerCancellationHandler;
  private final HandleRefundSettledHandler refundSettledHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final String commandsQueueName;
  private final String repliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public BookingMessagingRuntimeWorker(
      boolean enabled,
      SpringDataBookingOutboxRepository outboxRepository,
      TransactionRunner transactions,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      String commandsQueueName,
      String repliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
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
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.commandsQueueName =
        Objects.requireNonNull(commandsQueueName, "commandsQueueName required");
    this.repliesQueueName = Objects.requireNonNull(repliesQueueName, "repliesQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::relayOutbox, 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> pollQueue(commandsQueueName), 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> pollQueue(repliesQueueName), 400, 400, TimeUnit.MILLISECONDS);
    LOGGER.info(
        "BookingMessagingRuntimeWorker started (outbox + {} + {})",
        commandsQueueName,
        repliesQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    List<BookingOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (BookingOutboxJpaEntity row : pending) {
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
              row.markPublished();
              outboxRepository.save(row);
              return null;
            });
      } catch (JsonProcessingException | RuntimeException ex) {
        LOGGER.warn("Booking outbox relay error id={}: {}", row.getId(), ex.getMessage());
      }
    }
  }

  private void pollQueue(String queueName) {
    try {
      String qUrl = queueUrl(queueName);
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
        if (handleInbound(msg.body())) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Booking SQS poll error queue={}: {}", queueName, ex.getMessage());
    }
  }

  private boolean handleInbound(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type =
          root.path("commandType")
              .asText(root.path("eventType").asText(root.path("replyType").asText("")));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      UUID msgId =
          parseUuidOrRandom(root.path("eventId").asText(root.path("messageId").asText("")));
      UUID opId = parseUuidOrRandom(root.path("operationId").asText(""));

      switch (type) {
        case "MaterializeBooking", "ReservationHeld" -> {
          UUID resId = UUID.fromString(payload.path("reservationId").asText());
          UUID customerId = UUID.fromString(payload.path("customerId").asText());
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID eventId =
              payload.hasNonNull("eventId")
                  ? UUID.fromString(payload.get("eventId").asText())
                  : perfId;
          UUID campId = UUID.fromString(payload.path("campaignId").asText());
          UUID offerId = UUID.fromString(payload.path("offerId").asText());
          UUID catId = UUID.fromString(payload.path("categoryId").asText());
          int qty = payload.path("quantity").asInt(1);
          long unitPrice =
              payload.hasNonNull("unitPriceMinor")
                  ? payload.get("unitPriceMinor").asLong()
                  : payload.path("priceMinorUnits").asLong(100_000L);
          String currency = payload.path("currency").asText("VND");
          Instant now = Instant.now();
          Instant checkoutDeadline =
              payload.hasNonNull("checkoutDeadline")
                  ? Instant.parse(payload.get("checkoutDeadline").asText())
                  : (payload.hasNonNull("expiresAt")
                      ? Instant.parse(payload.get("expiresAt").asText())
                      : now.plusSeconds(600L));
          boolean cancelEnabled = payload.path("cancellationEnabled").asBoolean(true);
          Instant cancelDeadline =
              payload.hasNonNull("cancellationDeadline")
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : (cancelEnabled ? now.plusSeconds(3600L) : null);
          Instant checkInClosesAt =
              payload.hasNonNull("checkInClosesAt")
                  ? Instant.parse(payload.get("checkInClosesAt").asText())
                  : now.plusSeconds(7200L);
          materializeHandler.handle(
              new MaterializeBookingCommand(
                  msgId,
                  opId,
                  resId,
                  customerId,
                  eventId,
                  perfId,
                  campId,
                  offerId,
                  catId,
                  qty,
                  unitPrice,
                  currency,
                  checkoutDeadline,
                  cancelEnabled,
                  cancelDeadline,
                  checkInClosesAt));
          return true;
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
          return true;
        }
        case "BookingTicketsAvailable", "BookingEntitlementBlocked", "EntitlementResult" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String resultType =
              payload
                  .path("resultType")
                  .asText("BookingTicketsAvailable".equals(type) ? "AVAILABLE" : "BLOCKED");
          Instant verifiedAt =
              payload.hasNonNull("availableVerifiedAt")
                  ? Instant.parse(payload.get("availableVerifiedAt").asText())
                  : null;
          String reason = payload.path("reason").asText("");
          entitlementResultHandler.handle(
              new HandleEntitlementResultCommand(
                  bookingId, msgId, opId, resultType, verifiedAt, reason));
          return true;
        }
        case "RefundSettled" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          String ref = payload.path("providerRefundReference").asText("refund-confirmed");
          refundSettledHandler.handle(new HandleRefundSettledCommand(bookingId, msgId, opId, ref));
          return true;
        }
        case "StartOrganizerCancellationRefunds", "HandleOrganizerCancellation" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED_PERFORMANCE");
          organizerCancellationHandler.handle(
              new HandleOrganizerCancellationCommand(perfId, msgId, opId, reason));
          return true;
        }
        default -> {
          LOGGER.debug("Ignoring unrecognized booking message type={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.warn("Ignoring malformed booking inbound message: {}", ex.getMessage());
      return true;
    } catch (RuntimeException ex) {
      LOGGER.warn("Error handling booking inbound message: {}", ex.getMessage());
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

  private static UUID parseUuidOrRandom(String raw) {
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return UUID.randomUUID();
    }
  }
}
