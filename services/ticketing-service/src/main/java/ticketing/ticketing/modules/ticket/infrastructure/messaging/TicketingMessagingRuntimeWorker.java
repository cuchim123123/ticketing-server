package ticketing.ticketing.modules.ticket.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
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
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementCommand;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataPerformanceGateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.TicketingOutboxJpaEntity;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

/**
 * Production Ticketing runtime worker: relays transactional outbox to SQS FIFO (Booking replies)
 * and Kafka ({@code ticketing.ticketing.events.v1}), and consumes {@code ticketing-commands.fifo}
 * for gate registration, ES256 ticket issuance, irreversible entitlement blocking, and performance
 * cancellation check-in gate closure barriers.
 */
public final class TicketingMessagingRuntimeWorker {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TicketingMessagingRuntimeWorker.class);

  private final boolean enabled;
  private final SpringDataTicketingOutboxRepository outboxRepository;
  private final SpringDataPerformanceGateRepository gateRepository;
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
  private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);

  public TicketingMessagingRuntimeWorker(
      boolean enabled,
      SpringDataTicketingOutboxRepository outboxRepository,
      SpringDataPerformanceGateRepository gateRepository,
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
    this.outboxRepository = Objects.requireNonNull(outboxRepository, "outboxRepository required");
    this.gateRepository = Objects.requireNonNull(gateRepository, "gateRepository required");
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
    executor.scheduleWithFixedDelay(this::relayOutbox, 250, 250, TimeUnit.MILLISECONDS);
    executor.scheduleWithFixedDelay(this::pollCommands, 300, 300, TimeUnit.MILLISECONDS);
    LOGGER.info("TicketingMessagingRuntimeWorker started (outbox + {})", commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
  }

  public void relayOutbox() {
    List<TicketingOutboxJpaEntity> pending =
        transactions.execute(
            () -> outboxRepository.findTop25ByStatusOrderByOccurredAtAsc("PENDING"));
    for (TicketingOutboxJpaEntity row : pending) {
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
        LOGGER.warn("Ticketing outbox relay error id={}: {}", row.getId(), ex.getMessage());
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
      LOGGER.warn("Ticketing commands poll error: {}", ex.getMessage());
    }
  }

  private boolean handleCommand(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      UUID msgId = parseUuidOrRandom(root.path("eventId").asText(""));
      String opIdStr = root.path("operationId").asText(UUID.randomUUID().toString());
      UUID opId = parseUuidOrRandom(opIdStr);

      switch (type) {
        case "RegisterPerformanceGate" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          Instant now = clock.instant();
          Instant opensAt =
              payload.hasNonNull("checkInOpensAt")
                  ? Instant.parse(payload.get("checkInOpensAt").asText())
                  : now.minusSeconds(300L);
          Instant closesAt =
              payload.hasNonNull("checkInClosesAt")
                  ? Instant.parse(payload.get("checkInClosesAt").asText())
                  : now.plusSeconds(86_400L);
          boolean cancelEnabled = payload.path("cancellationEnabled").asBoolean(true);
          Instant cancelDeadline =
              payload.hasNonNull("cancellationDeadline")
                  ? Instant.parse(payload.get("cancellationDeadline").asText())
                  : (cancelEnabled ? opensAt.minusSeconds(3600L) : null);
          registerGateHandler.handle(
              new RegisterPerformanceGateCommand(
                  perfId, opensAt, closesAt, cancelEnabled, cancelDeadline));
          return true;
        }
        case "IssueTickets" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID catId = UUID.fromString(payload.path("categoryId").asText());
          UUID customerId = UUID.fromString(payload.path("customerId").asText());
          int qty = payload.path("quantity").asInt(1);
          ensureGateExistsIfMissing(perfId);
          issueTicketsHandler.handle(
              new IssueTicketsCommand(bookingId, perfId, catId, customerId, qty, msgId, opId));
          return true;
        }
        case "BlockBookingEntitlement" -> {
          UUID bookingId = UUID.fromString(payload.path("bookingId").asText());
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          UUID customerId =
              payload.hasNonNull("customerId")
                  ? UUID.fromString(payload.get("customerId").asText())
                  : bookingId;
          String cancelType = payload.path("cancellationType").asText("ORDINARY");
          String reason = payload.path("reason").asText(cancelType);
          ensureGateExistsIfMissing(perfId);
          blockEntitlementHandler.handle(
              new BlockBookingEntitlementCommand(
                  bookingId, perfId, customerId, cancelType, reason, opId));
          return true;
        }
        case "ClosePerformanceCheckInGate", "PerformanceCancellationBarrier" -> {
          UUID perfId = UUID.fromString(payload.path("performanceId").asText());
          String reason = payload.path("reason").asText("ORGANIZER_CANCELLED");
          ensureGateExistsIfMissing(perfId);
          closeGateHandler.handle(new ClosePerformanceGateCommand(perfId, msgId, opId, reason));
          Map<String, Object> ack = new LinkedHashMap<>();
          ack.put("replyType", "CancellationBarrierAck");
          ack.put("aggregateId", perfId.toString());
          ack.put("participant", "TICKETING");
          ack.put("operationId", opIdStr);
          ack.put("sealedReservationCount", 0);
          sqsClient.sendMessage(
              SendMessageRequest.builder()
                  .queueUrl(queueUrl(catalogRepliesQueueName))
                  .messageGroupId(perfId.toString())
                  .messageDeduplicationId("cancel-ack-tkt-" + perfId + "-" + opIdStr)
                  .messageBody(objectMapper.writeValueAsString(ack))
                  .build());
          return true;
        }
        default -> {
          LOGGER.debug("Ignoring unrecognized ticketing commandType={}", type);
          return true;
        }
      }
    } catch (JsonProcessingException | IllegalArgumentException | SdkException ex) {
      LOGGER.warn("Ticketing command handling error: {}", ex.getMessage());
      return true;
    } catch (RuntimeException ex) {
      LOGGER.warn("Ticketing handler error: {}", ex.getMessage());
      return true;
    }
  }

  private void ensureGateExistsIfMissing(UUID perfId) {
    boolean exists = transactions.execute(() -> gateRepository.existsById(perfId));
    if (!exists) {
      Instant now = clock.instant();
      registerGateHandler.handle(
          new RegisterPerformanceGateCommand(
              perfId,
              now.minusSeconds(300L),
              now.plusSeconds(86_400L),
              true,
              now.plusSeconds(43_200L)));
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
