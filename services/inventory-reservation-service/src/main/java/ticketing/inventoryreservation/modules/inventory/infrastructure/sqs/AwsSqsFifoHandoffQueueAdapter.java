package ticketing.inventoryreservation.modules.inventory.infrastructure.sqs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.inventoryreservation.modules.inventory.application.models.HandoffEnvelope;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.FifoHandoffQueuePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.SealMarker;

/**
 * Production AWS SDK v2 SQS FIFO ordered handoff adapter (inventory.persistence.fifo).
 *
 * <p>Enforces ADR-01:
 *
 * <ul>
 *   <li>Single {@code SendMessage} per immutable {@code MUTATION_BATCH} or same-group {@code SEAL}
 *       (never {@code SendMessageBatch}).
 *   <li>Stable {@code MessageGroupId = performanceId:laneId} (no epoch suffix).
 *   <li>Explicit deterministic {@code MessageDeduplicationId}.
 *   <li>Returns {@code false} on broker timeout/error so caller responds {@code 202 PROCESSING}
 *       instead of {@code 201 HELD}.
 * </ul>
 */
public final class AwsSqsFifoHandoffQueueAdapter implements FifoHandoffQueuePort {
  private static final Logger LOGGER = LoggerFactory.getLogger(AwsSqsFifoHandoffQueueAdapter.class);

  private final SqsClient sqsClient;
  private final String queueName;
  private final ObjectMapper objectMapper;
  private volatile String resolvedQueueUrl;

  public AwsSqsFifoHandoffQueueAdapter(
      SqsClient sqsClient, String queueName, ObjectMapper objectMapper) {
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.queueName = Objects.requireNonNull(queueName, "queueName required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required");
  }

  @Override
  public boolean sendMutationBatch(MutationBatch batch, Instant now) {
    String groupId = batch.laneKey().fifoGroupId();
    String dedupeId =
        "batch-"
            + batch.laneKey().performanceId()
            + "-"
            + batch.laneKey().laneId()
            + "-e"
            + batch.epoch()
            + "-s"
            + batch.fromSeq()
            + "-"
            + batch.toSeq();
    StoredHandoffPayload payload = new StoredHandoffPayload("MUTATION_BATCH", batch, null, now);
    return sendSingle(groupId, dedupeId, payload);
  }

  @Override
  public boolean sendSeal(SealMarker seal, Instant now) {
    String groupId = seal.laneKey().fifoGroupId();
    String dedupeId =
        "seal-"
            + seal.laneKey().performanceId()
            + "-"
            + seal.laneKey().laneId()
            + "-e"
            + seal.oldEpoch()
            + "-"
            + seal.sealId();
    StoredHandoffPayload payload = new StoredHandoffPayload("SEAL", null, seal, now);
    return sendSingle(groupId, dedupeId, payload);
  }

  private boolean sendSingle(String groupId, String dedupeId, StoredHandoffPayload payload) {
    try {
      String body = objectMapper.writeValueAsString(payload);
      sqsClient.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(queueUrl())
              .messageGroupId(groupId)
              .messageDeduplicationId(dedupeId)
              .messageBody(body)
              .build());
      return true;
    } catch (JsonProcessingException ex) {
      LOGGER.error("Failed serializing SQS FIFO handoff payload groupId={}", groupId, ex);
      return false;
    } catch (SdkException ex) {
      LOGGER.warn(
          "SQS FIFO SendMessage failed/ambiguous for groupId={}: {}", groupId, ex.getMessage());
      return false;
    }
  }

  @Override
  public List<HandoffEnvelope> receive(int maxMessages) {
    int limit = Math.max(1, Math.min(10, maxMessages));
    try {
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(queueUrl())
                      .maxNumberOfMessages(limit)
                      .waitTimeSeconds(1)
                      .messageSystemAttributeNamesWithStrings(
                          "MessageGroupId", "MessageDeduplicationId")
                      .build())
              .messages();
      List<HandoffEnvelope> result = new ArrayList<>(messages.size());
      for (Message msg : messages) {
        try {
          StoredHandoffPayload parsed =
              objectMapper.readValue(msg.body(), StoredHandoffPayload.class);
          String groupId = msg.attributesAsStrings().getOrDefault("MessageGroupId", "unknown");
          String dedupeId =
              msg.attributesAsStrings().getOrDefault("MessageDeduplicationId", msg.messageId());
          result.add(
              new HandoffEnvelope(
                  msg.messageId(),
                  msg.receiptHandle(),
                  groupId,
                  dedupeId,
                  parsed.mutationBatch(),
                  parsed.sealMarker(),
                  parsed.enqueuedAt() != null ? parsed.enqueuedAt() : Instant.now()));
        } catch (JsonProcessingException ex) {
          LOGGER.error("Corrupt SQS FIFO message id={} body parse failed", msg.messageId(), ex);
        }
      }
      return result;
    } catch (SdkException ex) {
      LOGGER.warn("SQS FIFO ReceiveMessage failed for queue={}: {}", queueName, ex.getMessage());
      return List.of();
    }
  }

  @Override
  public void deleteMessage(String receiptHandle) {
    if (receiptHandle == null || receiptHandle.isBlank()) {
      return;
    }
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(queueUrl()).receiptHandle(receiptHandle).build());
  }

  private String queueUrl() {
    String url = resolvedQueueUrl;
    if (url == null) {
      url =
          sqsClient
              .getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build())
              .queueUrl();
      resolvedQueueUrl = url;
    }
    return url;
  }

  private record StoredHandoffPayload(
      String kind, MutationBatch mutationBatch, SealMarker sealMarker, Instant enqueuedAt) {}
}
