package ticketing.ticketing.modules.ticket.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementCommand;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.UuidTicketingIdGenerator;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingSchedulerLeaseRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingOutboxJpaEntity;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingSchedulerLeaseJpaEntity;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * Production Ticketing runtime worker: SKIP LOCKED transactional outbox relay (SQS FIFO + awaited
 * Kafka on {@code ticketing.entitlement.events.v1} with optional Debezium CDC mode), idempotent
 * {@code ticketing-commands.fifo} consumer (without fake gate fabrication; emitting PublicationAck
 * and CancellationBarrierAck), and DB-leased CREATED-entitlement recovery / cutoff-K sweeper.
 */
public final class TicketingMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TicketingMessagingRuntimeWorker.class);
  private static final long LEASE_SECONDS = 25L;
  private static final long STALE_CREATED_SECONDS = 15L;

  private final boolean enabled;
  private final boolean kafkaRelayEnabled;
  private final SpringDataTicketingOutboxRepository outboxRepository;
  private final SpringDataTicketingSchedulerLeaseRepository leaseRepository;
  private final TicketingRepository ticketingRepository;
  private final TransactionRunner transactions;
  private final RegisterPerformanceGateHandler registerGateHandler;
  private final IssueTicketsHandler issueTicketsHandler;
  private final BlockBookingEntitlementHandler blockEntitlementHandler;
  private final ClosePerformanceGateHandler closeGateHandler;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String eventsTopic;
  private final String instanceId = "ticketing-" + UuidTicketingIdGenerator.nextUuidV7();
  private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(3);

  public TicketingMessagingRuntimeWorker(
      boolean enabled,
      boolean kafkaRelayEnabled,
      SpringDataTicketingOutboxRepository outboxRepository,
      SpringDataTicketingSchedulerLeaseRepository leaseRepository,
      TicketingRepository ticketingRepository,
      TransactionRunner transactions,
      RegisterPerformanceGateHandler registerGateHandler,
      IssueTicketsHandler issueTicketsHandler,
      BlockBookingEntitlementHandler blockEntitlementHandler,
      ClosePerformanceGateHandler closeGateHandler,
      SqsClient sqsClient,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock,
      String commandsQueueName,
      String catalogRepliesQueueName,
      String eventsTopic) {
    this.enabled = enabled;
    this.kafkaRelayEnabled = kafkaRelayEnabled;
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.leaseRepository = Objects.requireNonNull(leaseRepository, "leaseRepository required");
    this.ticketingRepository =
        Objects.requireNonNull(ticketingRepository, "ticketingRepository required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.registerGateHandler =
        Objects.requireNonNull(registerGateHandler, "registerGateHandler required");
    this.issueTicketsHandler =
        Objects.requireNonNull(issueTicketsHandler, "issueTicketsHandler required");
    this.blockEntitlementHandler =
        Objects.requireNonNull(blockEntitlementHandler, "blockEntitlementHandler required");
    this.closeGateHandler = Objects.requireNonNull(closeGateHandler, "closeGateHandler required");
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
    executor.scheduleWithFixedDelay(
        () -> runGuarded("outbox", this::relayOutbox), 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("commands", this::pollCommands), 300, 300, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(
        () -> runGuarded("created-recovery", this::reconcileStaleCreatedEntitlements),
        5000,
        5000,
        TimeUnit.MILLISECONDS);
    LOGGER.info(
        "TicketingMessagingRuntimeWorker started (outbox kafkaRelay={} + {} + recovery)",
        kafkaRelayEnabled,
        commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    Instant now = clock.instant();
    transactions.execute(
        () -> {
          List<TicketingOutboxJpaEntity> batch =
              kafkaRelayEnabled
                  ? outboxRepository.findClaimableBatch(now, 25)
                  : outboxRepository.findClaimableSqsBatch(now, 25);
          for (TicketingOutboxJpaEntity row : batch) {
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
                kafkaTemplate
                    .send(eventsTopic, row.getPartitionOrGroupKey(), body)
                    .get(5, TimeUnit.SECONDS);
              }
              row.markPublished(clock.instant());
              outboxRepository.save(row);
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
              row.markRetryOrFailed(clock.instant());
              outboxRepository.save(row);
              return null;
            } catch (JsonProcessingException
                | ExecutionException
                | TimeoutException
                | RuntimeException ex) {
              LOGGER.warn(
                  "Ticketing outbox relay error id={} attempt={}: {}",
                  row.getId(),
                  row.getAttemptCount() + 1,
                  ex.getMessage());
              row.markRetryOrFailed(clock.instant());
              outboxRepository.save(row);
            }
          }
          return null;
        });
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
        if (handleCommand(msg)) {
          sqsClient.deleteMessage(
              DeleteMessageRequest.builder()
                  .queueUrl(qUrl)
                  .receiptHandle(msg.receiptHandle())
                  .build());
        }
      }
    } catch (SdkException ex) {
      LOGGER.warn("Ticketing commands poll error: {}", ex.getMessage());
    }
  }

  public void reconcileStaleCreatedEntitlements() {
    if (!tryAcquireLease("ticketing-created-recovery")) {
      return;
    }
    Instant cutoff = clock.instant().minusSeconds(STALE_CREATED_SECONDS);
    List<BookingEntitlement> stale =
        transactions.execute(
            () -> ticketingRepository.findCreatedEntitlementsOlderThan(cutoff, 50));
    for (BookingEntitlement ent : stale) {
      try {
        issueTicketsHandler.verifyAndPromoteCreatedEntitlement(
            ent.bookingId(),
            ent.performanceId(),
            ent.expectedQuantity(),
            UUID.nameUUIDFromBytes(("recover:" + ent.bookingId()).getBytes(StandardCharsets.UTF_8)),
            null);
      } catch (RuntimeException ex) {
        LOGGER.debug(
            "Deferred CREATED entitlement recovery booking={}: {}",
            ent.bookingId(),
            ex.getMessage());
      }
    }
  }

  private boolean handleCommand(Message msg) {
    try {
      JsonNode root = objectMapper.readTree(msg.body());
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String rawEventId = root.path("eventId").asText("");
      String rawOpId = root.path("operationId").asText("");
      UUID msgId = deterministicMessageId(msg.messageId(), rawEventId, type, rawOpId, msg.body());
      UUID opId = parseOrDeriveUuid(rawOpId, msgId);

      boolean fresh =
          Boolean.TRUE.equals(
              transactions.execute(
                  () ->
                      ticketingRepository.recordInboxOnce(
                          msgId, "upstream-command", opId, type, clock.instant())));
      if (!fresh) {
        return true;
      }

      switch (type) {
        case "RegisterPerformanceGate", "PerformancePublicationRequested" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          Instant opensAt = requireInstant(payload, "checkInOpensAt");
          Instant closesAt = requireInstant(payload, "checkInClosesAt");
          boolean cancelEnabled = payload.path("cancellationEnabled").asBoolean(true);
          Instant cancelDeadline =
              payload.hasNonNull("cancellationDeadline")
                      && !payload.get("cancellationDeadline").asText().isBlank()
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : null;
          registerGateHandler.handle(
              new RegisterPerformanceGateCommand(
                  perfId, opensAt, closesAt, cancelEnabled, cancelDeadline));
          sendCatalogReply("PublicationAck", perfId, opId, "pub-ack-tkt-");
          return true;
        }
        case "IssueTickets" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          UUID perfId = requireUuid(payload, "performanceId");
          UUID customerId = requireUuid(payload, "customerId");
          List<IssueTicketsCommand.TicketLine> lines = parseLines(payload);
          UUID fallbackCat =
              payload.hasNonNull("categoryId") && !payload.get("categoryId").asText().isBlank()
                  ? UUID.fromString(payload.get("categoryId").asText())
                  : null;
          int fallbackQty = payload.path("quantity").asInt(0);
          issueTicketsHandler.handle(
              new IssueTicketsCommand(
                  bookingId, perfId, fallbackCat, customerId, fallbackQty, lines, msgId, opId));
          return true;
        }
        case "BlockBookingEntitlement" -> {
          UUID bookingId = requireUuid(payload, "bookingId");
          UUID perfId = requireUuid(payload, "performanceId");
          UUID customerId = requireUuid(payload, "customerId");
          String cancelType = payload.path("cancellationType").asText("ORDINARY");
          String reason = payload.path("reason").asText(cancelType);
          blockEntitlementHandler.handle(
              new BlockBookingEntitlementCommand(
                  bookingId, perfId, customerId, cancelType, reason, opId));
          return true;
        }
        case "ClosePerformanceCheckInGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = requireUuid(payload, "performanceId");
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED");
          closeGateHandler.handle(new ClosePerformanceGateCommand(perfId, msgId, opId, reason));
          sendCatalogReply("CancellationBarrierAck", perfId, opId, "cancel-ack-tkt-");
          return true;
        }
        default -> {
          LOGGER.debug("Ignoring unrecognized ticketing commandType={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.error(
          "Malformed ticketing command messageId={}: {}", msg.messageId(), ex.getMessage());
      return false;
    } catch (RuntimeException ex) {
      LOGGER.warn(
          "Transient ticketing command failure messageId={} (will retry via SQS): {}",
          msg.messageId(),
          ex.getMessage());
      return false;
    }
  }

  private void sendCatalogReply(String replyType, UUID perfId, UUID opId, String dedupPrefix)
      throws JsonProcessingException {
    Map<String, Object> ack = new LinkedHashMap<>();
    ack.put("replyType", replyType);
    ack.put("aggregateId", perfId.toString());
    ack.put("participant", "TICKETING");
    ack.put("operationId", opId.toString());
    ack.put("sealedReservationCount", 0);
    sqsClient.sendMessage(
        SendMessageRequest.builder()
            .queueUrl(queueUrl(catalogRepliesQueueName))
            .messageGroupId(perfId.toString())
            .messageDeduplicationId(dedupPrefix + perfId + "-" + opId)
            .messageBody(objectMapper.writeValueAsString(ack))
            .build());
  }

  private static List<IssueTicketsCommand.TicketLine> parseLines(JsonNode payload) {
    JsonNode linesNode = payload.get("lines");
    if (linesNode == null || !linesNode.isArray() || linesNode.isEmpty()) {
      return List.of();
    }
    List<IssueTicketsCommand.TicketLine> result = new ArrayList<>(linesNode.size());
    int idx = 0;
    for (JsonNode item : linesNode) {
      int lineIndex = item.hasNonNull("lineIndex") ? item.get("lineIndex").asInt() : idx;
      UUID categoryId = requireUuid(item, "categoryId");
      int qty = item.path("quantity").asInt(0);
      if (qty <= 0) {
        throw new IllegalArgumentException("Line quantity must be > 0");
      }
      result.add(new IssueTicketsCommand.TicketLine(lineIndex, categoryId, qty));
      idx++;
    }
    return List.copyOf(result);
  }

  private boolean tryAcquireLease(String leaseName) {
    Instant now = clock.instant();
    return Boolean.TRUE.equals(
        transactions.execute(
            () -> {
              Optional<TicketingSchedulerLeaseJpaEntity> existing =
                  leaseRepository.findByLeaseNameForUpdate(leaseName);
              if (existing.isEmpty()) {
                leaseRepository.saveAndFlush(
                    new TicketingSchedulerLeaseJpaEntity(
                        leaseName, instanceId, now.plusSeconds(LEASE_SECONDS), now));
                return true;
              }
              TicketingSchedulerLeaseJpaEntity lease = existing.get();
              if (instanceId.equals(lease.getOwnerId()) || !lease.getExpiresAt().isAfter(now)) {
                lease.renew(instanceId, now.plusSeconds(LEASE_SECONDS), now);
                leaseRepository.saveAndFlush(lease);
                return true;
              }
              return false;
            }));
  }

  private static UUID deterministicMessageId(
      String sqsMessageId, String rawEventId, String type, String rawOpId, String body) {
    if (rawEventId != null && !rawEventId.isBlank()) {
      try {
        return UUID.fromString(rawEventId);
      } catch (IllegalArgumentException ignored) {
        LOGGER.debug("Non-UUID eventId={}, deriving deterministic UUID", rawEventId);
      }
    }
    String seed =
        (sqsMessageId != null && !sqsMessageId.isBlank())
            ? "sqs:" + sqsMessageId
            : type + ":" + rawOpId + ":" + body.hashCode();
    return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
  }

  private static UUID parseOrDeriveUuid(String raw, UUID fallback) {
    if (raw == null || raw.isBlank()) {
      return fallback;
    }
    try {
      return UUID.fromString(raw);
    } catch (IllegalArgumentException ex) {
      return UUID.nameUUIDFromBytes(raw.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static UUID requireUuid(JsonNode payload, String field) {
    String raw = payload.path(field).asText("");
    if (raw.isBlank()) {
      throw new IllegalArgumentException("Missing required UUID field: " + field);
    }
    return UUID.fromString(raw);
  }

  private static Instant requireInstant(JsonNode payload, String field) {
    String raw = payload.path(field).asText("");
    if (raw.isBlank()) {
      throw new IllegalArgumentException("Missing required timestamp field: " + field);
    }
    return Instant.parse(raw);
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

  private void runGuarded(String taskName, Runnable task) {
    try {
      task.run();
    } catch (Throwable ex) {
      LOGGER.error(
          "Uncaught error in ticketing runtime worker [{}]: {}", taskName, ex.getMessage());
    }
  }
}
