package ticketing.admission.modules.waitingroom.infrastructure.workers;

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
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;

/**
 * Production SQS FIFO command consumer & Kafka publisher for {@code admission-service} handling
 * campaign activation barriers, performance cancellation barriers, and Admission Redis cache
 * eviction.
 */
public final class AdmissionRuntimeWorkers {
  private static final Logger LOGGER = LoggerFactory.getLogger(AdmissionRuntimeWorkers.class);

  private final boolean enabled;
  private final OpenWaitingRoomHandler openWaitingRoomHandler;
  private final RedisAdmissionAcceleratedReadPort redisReadPort;
  private final SqsClient sqsClient;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final String commandsQueueName;
  private final String catalogRepliesQueueName;
  private final String campaignRepliesQueueName;
  private final String eventsTopic;
  private final ScheduledExecutorService executor;

  public AdmissionRuntimeWorkers(
      boolean enabled,
      OpenWaitingRoomHandler openWaitingRoomHandler,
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
    this.openWaitingRoomHandler =
        Objects.requireNonNull(openWaitingRoomHandler, "openWaitingRoomHandler required");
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
    this.executor = Executors.newScheduledThreadPool(1);
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::pollCommands, 400, 400, TimeUnit.MILLISECONDS);
    LOGGER.info("AdmissionRuntimeWorkers started consuming {}", commandsQueueName);
  }

  @PreDestroy
  public void stop() {
    executor.shutdownNow();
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
        if (handleMessage(msg.body())) {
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

  private boolean handleMessage(String body) {
    try {
      JsonNode root = objectMapper.readTree(body);
      String type = root.path("commandType").asText(root.path("eventType").asText(""));
      JsonNode payload =
          root.has("payload") && root.get("payload").isObject() ? root.get("payload") : root;
      String opId = root.path("operationId").asText(UUID.randomUUID().toString());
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
        redisReadPort.evictCampaign(campId);
        kafkaTemplate.send(eventsTopic, campId.toString(), body);
        sendReply(
            campaignRepliesQueueName,
            campId.toString(),
            "camp-adm-ack-" + campId + "-" + opId,
            "CampaignActivationAck",
            campId.toString(),
            opId,
            revision);
        return true;
      }

      if ("PerformanceCancellationBarrier".equals(type)
          || "CloseWaitingRoomForPerformance".equals(type)) {
        String perfId = payload.path("performanceId").asText();
        kafkaTemplate.send(eventsTopic, perfId, body);
        sendReply(
            catalogRepliesQueueName,
            perfId,
            "cancel-ack-adm-" + perfId,
            "CancellationBarrierAck",
            perfId,
            opId,
            0L);
        return true;
      }
      return true;
    } catch (JsonProcessingException | IllegalArgumentException ex) {
      LOGGER.error("Failed handling admission SQS message: {}", ex.getMessage());
      return true;
    }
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
    return sqsClient
        .getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build())
        .queueUrl();
  }
}
