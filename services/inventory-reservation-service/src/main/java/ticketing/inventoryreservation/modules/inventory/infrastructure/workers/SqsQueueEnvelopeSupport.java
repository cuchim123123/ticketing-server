package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

/** Shared SQS FIFO transport & JSON command/reply envelope builder for inventory workers. */
final class SqsQueueEnvelopeSupport {
  private static final Logger LOGGER = LoggerFactory.getLogger(SqsQueueEnvelopeSupport.class);
  private final SqsClient sqsClient;
  private final ObjectMapper objectMapper;
  private final ConcurrentHashMap<String, String> queueUrlCache = new ConcurrentHashMap<>();

  SqsQueueEnvelopeSupport(SqsClient sqsClient, ObjectMapper objectMapper) {
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
  }

  String queueUrl(String queueName) {
    return queueUrlCache.computeIfAbsent(
        queueName,
        name ->
            sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(name).build()).queueUrl());
  }

  List<Message> receiveMessages(String queueName, int maxMessages, int waitTimeSeconds) {
    return sqsClient
        .receiveMessage(
            ReceiveMessageRequest.builder()
                .queueUrl(queueUrl(queueName))
                .messageSystemAttributeNames(MessageSystemAttributeName.MESSAGE_GROUP_ID)
                .maxNumberOfMessages(maxMessages)
                .waitTimeSeconds(waitTimeSeconds)
                .build())
        .messages();
  }

  void resetVisibilityTimeout(String queueName, String receiptHandle) {
    try {
      sqsClient.changeMessageVisibility(
          ChangeMessageVisibilityRequest.builder()
              .queueUrl(queueUrl(queueName))
              .receiptHandle(receiptHandle)
              .visibilityTimeout(0)
              .build());
    } catch (SdkException ex) {
      LOGGER.debug(
          "Best-effort SQS visibility reset failed queue={}: {}", queueName, ex.getMessage());
    }
  }

  void forwardToDlq(String queueName, String groupId, String dedupeId, String body) {
    String dlqName =
        queueName.endsWith(".fifo")
            ? queueName.substring(0, queueName.length() - 5) + "-dlq.fifo"
            : queueName + "-dlq";
    try {
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl(dlqName))
              .messageGroupId(groupId)
              .messageDeduplicationId(dedupeId)
              .messageBody(body)
              .build());
    } catch (SdkException ex) {
      LOGGER.debug("Best-effort DLQ forward skipped dlq={}: {}", dlqName, ex.getMessage());
    }
  }

  void deleteMessage(String queueName, String receiptHandle) {
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder()
            .queueUrl(queueUrl(queueName))
            .receiptHandle(receiptHandle)
            .build());
  }

  void sendFifoOrThrow(String queueName, String groupId, String dedupeId, String body) {
    try {
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl(queueName))
              .messageGroupId(groupId)
              .messageDeduplicationId(dedupeId)
              .messageBody(body)
              .build());
    } catch (SdkException ex) {
      throw new IllegalStateException(
          "SQS FIFO send failed for queue=" + queueName + " groupId=" + groupId, ex);
    }
  }

  String buildCommandJson(String commandType, String payloadJson, String operationId)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("commandType", commandType);
    map.put("operationId", operationId);
    map.put("payload", objectMapper.readTree(payloadJson));
    return objectMapper.writeValueAsString(map);
  }

  String buildCampaignReplyJson(
      String replyType, String aggregateId, String participant, String operationId, long revision)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("replyType", replyType);
    map.put("aggregateId", aggregateId);
    map.put("participant", participant);
    map.put("operationId", operationId);
    map.put("revision", revision);
    return objectMapper.writeValueAsString(map);
  }

  String buildReplyJson(
      String replyType,
      String aggregateId,
      String participant,
      String operationId,
      List<String> sealedReservationIds)
      throws JsonProcessingException {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("replyType", replyType);
    map.put("aggregateId", aggregateId);
    map.put("participant", participant);
    map.put("operationId", operationId);
    map.put("sealedReservationIds", sealedReservationIds);
    return objectMapper.writeValueAsString(map);
  }
}
