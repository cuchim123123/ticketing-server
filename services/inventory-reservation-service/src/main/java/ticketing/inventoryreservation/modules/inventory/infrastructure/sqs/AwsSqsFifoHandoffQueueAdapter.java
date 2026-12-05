package ticketing.inventoryreservation.modules.inventory.infrastructure.sqs;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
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
 * <p>Surfaces malformed JSON messages as explicit {@link HandoffEnvelope#malformed} envelopes so
 * the persistence worker durably stages raw payload + broker metadata into DynamoDB poison staging
 * and quarantines the affected lane before deletion (never silently skipping or head-of-line
 * blocking forever).
 */
public final class AwsSqsFifoHandoffQueueAdapter implements FifoHandoffQueuePort {
  private static final Logger LOGGER = LoggerFactory.getLogger(AwsSqsFifoHandoffQueueAdapter.class);

  private final SqsClient sqsClient;
  private final String queueName;
  private final ObjectMapper objectMapper;
  private final int receiveWaitSeconds;
  private final AtomicLong totalReceiveCalls = new AtomicLong();
  private final AtomicLong totalReceiveNanos = new AtomicLong();
  private final AtomicLong totalDeleteCalls = new AtomicLong();
  private final AtomicLong totalDeleteNanos = new AtomicLong();
  private volatile String resolvedQueueUrl;

  public AwsSqsFifoHandoffQueueAdapter(
      SqsClient sqsClient, String queueName, ObjectMapper objectMapper) {
    this(sqsClient, queueName, objectMapper, 1);
  }

  public AwsSqsFifoHandoffQueueAdapter(
      SqsClient sqsClient, String queueName, ObjectMapper objectMapper, int receiveWaitSeconds) {
    this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient required");
    this.queueName = Objects.requireNonNull(queueName, "queueName required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.receiveWaitSeconds = Math.max(0, Math.min(20, receiveWaitSeconds));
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
      long recvStart = System.nanoTime();
      List<Message> messages =
          sqsClient
              .receiveMessage(
                  ReceiveMessageRequest.builder()
                      .queueUrl(queueUrl())
                      .maxNumberOfMessages(limit)
                      .waitTimeSeconds(receiveWaitSeconds)
                      .messageSystemAttributeNamesWithStrings(
                          "MessageGroupId", "MessageDeduplicationId")
                      .build())
              .messages();
      totalReceiveCalls.incrementAndGet();
      totalReceiveNanos.addAndGet(System.nanoTime() - recvStart);
      List<HandoffEnvelope> result = new ArrayList<>(messages.size());
      for (Message msg : messages) {
        String groupId = msg.attributesAsStrings().getOrDefault("MessageGroupId", "unknown");
        String dedupeId =
            msg.attributesAsStrings().getOrDefault("MessageDeduplicationId", msg.messageId());
        try {
          StoredHandoffPayload parsed =
              objectMapper.readValue(msg.body(), StoredHandoffPayload.class);
          if (parsed == null
              || (parsed.mutationBatch() == null && parsed.sealMarker() == null)
              || (parsed.mutationBatch() != null && parsed.sealMarker() != null)) {
            result.add(
                HandoffEnvelope.malformed(
                    msg.messageId(),
                    msg.receiptHandle(),
                    groupId,
                    dedupeId,
                    msg.body(),
                    "INVALID_ENVELOPE_STRUCTURE",
                    Instant.now()));
            continue;
          }
          result.add(
              new HandoffEnvelope(
                  msg.messageId(),
                  msg.receiptHandle(),
                  groupId,
                  dedupeId,
                  parsed.mutationBatch(),
                  parsed.sealMarker(),
                  parsed.enqueuedAt() != null ? parsed.enqueuedAt() : Instant.now(),
                  false,
                  msg.body(),
                  null));
        } catch (JsonProcessingException | IllegalArgumentException ex) {
          LOGGER.error(
              "Malformed SQS FIFO message id={} groupId={}: {}",
              msg.messageId(),
              groupId,
              ex.getMessage());
          result.add(
              HandoffEnvelope.malformed(
                  msg.messageId(),
                  msg.receiptHandle(),
                  groupId,
                  dedupeId,
                  msg.body(),
                  "JSON_PARSE_ERROR:" + ex.getMessage(),
                  Instant.now()));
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
    long delStart = System.nanoTime();
    sqsClient.deleteMessage(
        DeleteMessageRequest.builder().queueUrl(queueUrl()).receiptHandle(receiptHandle).build());
    totalDeleteCalls.incrementAndGet();
    totalDeleteNanos.addAndGet(System.nanoTime() - delStart);
  }

  @Override
  public void deleteMessages(List<String> receiptHandles) {
    List<String> valid = receiptHandles.stream().filter(h -> h != null && !h.isBlank()).toList();
    if (valid.isEmpty()) {
      return;
    }
    if (valid.size() == 1) {
      deleteMessage(valid.getFirst());
      return;
    }
    for (int i = 0; i < valid.size(); i += 10) {
      int end = Math.min(valid.size(), i + 10);
      List<DeleteMessageBatchRequestEntry> entries = new ArrayList<>(end - i);
      for (int j = i; j < end; j++) {
        entries.add(
            DeleteMessageBatchRequestEntry.builder()
                .id("d" + j)
                .receiptHandle(valid.get(j))
                .build());
      }
      long delStart = System.nanoTime();
      sqsClient.deleteMessageBatch(
          DeleteMessageBatchRequest.builder().queueUrl(queueUrl()).entries(entries).build());
      totalDeleteCalls.incrementAndGet();
      totalDeleteNanos.addAndGet(System.nanoTime() - delStart);
    }
  }

  public double averageReceiveMillis() {
    long c = totalReceiveCalls.get();
    return c == 0 ? 0.0 : (totalReceiveNanos.get() / 1_000_000.0) / c;
  }

  public double averageDeleteMillis() {
    long c = totalDeleteCalls.get();
    return c == 0 ? 0.0 : (totalDeleteNanos.get() / 1_000_000.0) / c;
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
