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
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingSchedulerLeaseJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.UuidBookingIdGenerator;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

/**
 * Reliable Booking Saga worker: SKIP-LOCKED transactional outbox relay (awaited Kafka/SQS ACKs +
 * backoff + Debezium toggle), non-deleting SQS FIFO consumers with deterministic inbox IDs and
 * authoritative multi-line commercial parsing, plus DB-leased checkout-deadline and cutoff-K
 * sweepers.
 */
public final class BookingMessagingRuntimeWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(BookingMessagingRuntimeWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;
  private static final Duration LEASE_DURATION = Duration.ofSeconds(15);
  private static final String LEASE_CHECKOUT_EXPIRY = "booking-checkout-expiry";
  private static final String LEASE_CHECKIN_CLOSE_K = "booking-checkin-close-k";

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final String holderId;
  private final SpringDataBookingOutboxRepository outboxRepository;
  private final SpringDataBookingSchedulerLeaseRepository leaseRepository;
  private final TransactionRunner transactions;
  private final MaterializeBookingHandler materializeHandler;
  private final ApplyPaymentOutcomeHandler paymentOutcomeHandler;
  private final HandleEntitlementResultHandler entitlementResultHandler;
  private final HandleOrganizerCancellationHandler organizerCancellationHandler;
  private final HandleRefundSettledHandler refundSettledHandler;
  private final SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler;
  private final SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler;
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
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(5);

  private record CachedCatalogTerms(
      UUID eventId,
      boolean cancellationEnabled,
      Instant cancellationDeadline,
      Instant checkInClosesAt,
      Instant expiresAt) {}

  public BookingMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      String holderId,
      SpringDataBookingOutboxRepository outboxRepository,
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
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.holderId =
        (holderId == null || holderId.isBlank())
            ? "booking-" + UuidBookingIdGenerator.nextUuidV7()
            : holderId.trim();
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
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
    LOGGER.info(
        "BookingMessagingRuntimeWorker started holder={} (outbox + {} + {} + sweepers)",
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
      if (tryAcquireOrRenewLease(LEASE_CHECKOUT_EXPIRY)) {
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
      if (tryAcquireOrRenewLease(LEASE_CHECKIN_CLOSE_K)) {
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

  public void relayOutbox() {
    transactions.execute(
        () -> {
          Instant now = clock.instant();
          List<BookingOutboxJpaEntity> pending =
              kafkaRelayEnabled
                  ? outboxRepository.findClaimableBatch(now)
                  : outboxRepository.findClaimableSqsBatch(now);
          Set<String> failedSqsGroups = new HashSet<>();
          for (BookingOutboxJpaEntity row : pending) {
            boolean isSqs = "SQS".equalsIgnoreCase(row.getDestinationType());
            if (!isSqs && !kafkaRelayEnabled) {
              continue;
            }
            String sqsGroupKey =
                isSqs
                    ? normalizeFifoQueue(row.getTopicOrQueue()) + "|" + row.getPartitionOrGroupKey()
                    : null;
            if (sqsGroupKey != null && failedSqsGroups.contains(sqsGroupKey)) {
              // Preserve strict FIFO ordering within the same (queue, messageGroupId) when an
              // earlier command failed transiently in this relay batch.
              continue;
            }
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

              if (isSqs) {
                String queue = normalizeFifoQueue(row.getTopicOrQueue());
                sqsClient.sendMessage(
                    SendMessageRequest.builder()
                        .queueUrl(queueUrl(queue))
                        .messageGroupId(row.getPartitionOrGroupKey())
                        .messageDeduplicationId(row.getId().toString())
                        .messageBody(body)
                        .build());
              } else {
                kafkaTemplate
                    .send(eventsTopic, row.getPartitionOrGroupKey(), body)
                    .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
              }
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
              if (sqsGroupKey != null) {
                failedSqsGroups.add(sqsGroupKey);
              }
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
              return null;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn("Booking outbox relay error id={}: {}", row.getId(), ex.getMessage());
              if (sqsGroupKey != null) {
                failedSqsGroups.add(sqsGroupKey);
              }
              row.recordFailure(clock.instant());
              outboxRepository.save(row);
            }
          }
          return null;
        });
  }

  private void pollQueue(String queueName) {
    try {
      String qUrl = queueUrl(queueName);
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
        if (handleInbound(msg.messageId(), msg.body())) {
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

  private boolean handleInbound(String sqsMessageId, String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type =
          root.path("commandType")
              .asText(root.path("eventType").asText(root.path("replyType").asText("")));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      UUID msgId =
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
      LOGGER.warn("Malformed booking inbound message left for DLQ redrive: {}", ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn("Transient booking inbound error (will retry): {}", ex.getMessage());
      return false;
    }
  }

  private MaterializeBookingCommand parseMaterializeCommand(
      UUID msgId, UUID opId, JsonNode payload) {
    UUID resId = UUID.fromString(payload.path("reservationId").asText());
    UUID customerId = UUID.fromString(payload.path("customerId").asText());
    UUID perfId = UUID.fromString(payload.path("performanceId").asText());
    boolean needsCatalogTerms =
        !payload.has("cancellationEnabled")
            || !payload.hasNonNull("eventId")
            || !payload.hasNonNull("checkInClosesAt");
    CachedCatalogTerms catalogTerms = needsCatalogTerms ? fetchCatalogTerms(perfId) : null;

    UUID eventId =
        payload.hasNonNull("eventId")
            ? UUID.fromString(payload.get("eventId").asText())
            : (catalogTerms != null && catalogTerms.eventId() != null
                ? catalogTerms.eventId()
                : perfId);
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

    boolean cancelEnabled =
        payload.has("cancellationEnabled")
            ? payload.path("cancellationEnabled").asBoolean(false)
            : (catalogTerms != null && catalogTerms.cancellationEnabled());
    Instant cancelDeadline =
        payload.hasNonNull("cancellationDeadline")
            ? Instant.parse(payload.get("cancellationDeadline").asText())
            : (catalogTerms != null ? catalogTerms.cancellationDeadline() : null);
    Instant checkInClosesAt =
        payload.hasNonNull("checkInClosesAt")
            ? Instant.parse(payload.get("checkInClosesAt").asText())
            : (catalogTerms != null && catalogTerms.checkInClosesAt() != null
                ? catalogTerms.checkInClosesAt()
                : checkoutDeadline.plusSeconds(7200L));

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
        lines);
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
      CachedCatalogTerms fresh =
          new CachedCatalogTerms(
              evId, cancelEnabled, cancelDeadline, checkInClosesAt, now.plusSeconds(60L));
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

  private boolean tryAcquireOrRenewLease(String leaseKey) {
    return transactions.execute(
        () -> {
          Instant now = clock.instant();
          Instant until = now.plus(LEASE_DURATION);
          var existing = leaseRepository.findByLeaseKeyForUpdate(leaseKey);
          if (existing.isEmpty()) {
            leaseRepository.saveAndFlush(
                new BookingSchedulerLeaseJpaEntity(leaseKey, holderId, until));
            return true;
          }
          BookingSchedulerLeaseJpaEntity lease = existing.get();
          if (holderId.equals(lease.getHolderId()) || !lease.getLeaseUntil().isAfter(now)) {
            lease.setHolderId(holderId);
            lease.setLeaseUntil(until);
            leaseRepository.saveAndFlush(lease);
            return true;
          }
          return false;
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
