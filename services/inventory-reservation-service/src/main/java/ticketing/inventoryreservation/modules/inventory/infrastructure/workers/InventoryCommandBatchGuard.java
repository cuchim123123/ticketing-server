package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.time.Clock;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;

/**
 * SQS FIFO batch processor enforcing per-group causal ordering, visibility reset on skipped tail
 * messages, bounded retries, permanent poison quarantine, and fail-closed unknown command handling
 * (AUD-02, AUD-05).
 */
final class InventoryCommandBatchGuard {
  static final int MAX_TRANSIENT_ATTEMPTS = 15;
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryCommandBatchGuard.class);

  enum CommandDisposition {
    SUCCEEDED,
    TRANSIENT_FAILURE,
    PERMANENT_POISON
  }

  record DispatchOutcome(CommandDisposition disposition, String commandType, String reason) {
    static DispatchOutcome succeeded(String commandType) {
      return new DispatchOutcome(CommandDisposition.SUCCEEDED, commandType, "");
    }

    static DispatchOutcome transientFailure(String commandType, String reason) {
      return new DispatchOutcome(CommandDisposition.TRANSIENT_FAILURE, commandType, reason);
    }

    static DispatchOutcome permanentPoison(String commandType, String reason) {
      return new DispatchOutcome(CommandDisposition.PERMANENT_POISON, commandType, reason);
    }
  }

  @FunctionalInterface
  interface CommandBodyDispatcher {
    DispatchOutcome dispatch(String rawBody);
  }

  private final InventoryJournalStorePort journalStore;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final Clock clock;

  InventoryCommandBatchGuard(
      InventoryJournalStorePort journalStore, SqsQueueEnvelopeSupport sqsSupport, Clock clock) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.sqsSupport = Objects.requireNonNull(sqsSupport, "sqsSupport required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  void processBatch(String queueName, List<Message> messages, CommandBodyDispatcher dispatcher) {
    Set<String> failedGroups = new HashSet<>();
    Set<String> quarantinedGroups = new HashSet<>();

    for (Message msg : messages) {
      String groupKey = resolveGroupKey(queueName, msg);
      String messageId = resolveMessageId(msg);

      if (failedGroups.contains(groupKey)) {
        sqsSupport.resetVisibilityTimeout(queueName, msg.receiptHandle());
        continue;
      }

      if (quarantinedGroups.contains(groupKey)
          || journalStore.isCommandGroupQuarantined(groupKey)) {
        quarantinedGroups.add(groupKey);
        Instant now = clock.instant();
        journalStore.quarantineCommandGroup(
            groupKey,
            messageId,
            "BARRIER_TAIL",
            msg.body(),
            "Prior command in FIFO group quarantined",
            now);
        sqsSupport.forwardToDlq(queueName, groupKey, "dlq-" + messageId, msg.body());
        sqsSupport.deleteMessage(queueName, msg.receiptHandle());
        continue;
      }

      DispatchOutcome outcome = dispatcher.dispatch(msg.body());
      switch (outcome.disposition()) {
        case SUCCEEDED -> {
          journalStore.clearCommandRetryCount(messageId);
          sqsSupport.deleteMessage(queueName, msg.receiptHandle());
        }
        case PERMANENT_POISON -> {
          Instant now = clock.instant();
          LOGGER.error(
              "Quarantining permanent poison inventory command queue={} group={} msgId={} type={}"
                  + " reason={}",
              queueName,
              groupKey,
              messageId,
              outcome.commandType(),
              outcome.reason());
          journalStore.quarantineCommandGroup(
              groupKey,
              messageId,
              outcome.commandType(),
              msg.body(),
              "PERMANENT_POISON:" + outcome.reason(),
              now);
          sqsSupport.forwardToDlq(queueName, groupKey, "dlq-" + messageId, msg.body());
          sqsSupport.deleteMessage(queueName, msg.receiptHandle());
          quarantinedGroups.add(groupKey);
        }
        case TRANSIENT_FAILURE -> {
          Instant now = clock.instant();
          int attempts =
              journalStore.incrementCommandRetryCount(messageId, groupKey, outcome.reason(), now);
          if (attempts >= MAX_TRANSIENT_ATTEMPTS) {
            LOGGER.error(
                "Quarantining inventory command after {} attempts queue={} group={} msgId={}"
                    + " type={} reason={}",
                attempts,
                queueName,
                groupKey,
                messageId,
                outcome.commandType(),
                outcome.reason());
            journalStore.quarantineCommandGroup(
                groupKey,
                messageId,
                outcome.commandType(),
                msg.body(),
                "RETRY_EXHAUSTED(" + attempts + "):" + outcome.reason(),
                now);
            sqsSupport.forwardToDlq(queueName, groupKey, "dlq-" + messageId, msg.body());
            sqsSupport.deleteMessage(queueName, msg.receiptHandle());
            quarantinedGroups.add(groupKey);
          } else {
            LOGGER.warn(
                "Transient inventory command failure attempt={}/{} queue={} group={} msgId={}"
                    + " type={} reason={}",
                attempts,
                MAX_TRANSIENT_ATTEMPTS,
                queueName,
                groupKey,
                messageId,
                outcome.commandType(),
                outcome.reason());
            failedGroups.add(groupKey);
          }
        }
      }
    }
  }

  static boolean isPermanentException(Throwable ex) {
    return ex instanceof JsonProcessingException || ex instanceof IllegalArgumentException;
  }

  private static String resolveGroupKey(String queueName, Message msg) {
    if (msg.hasAttributes()) {
      String groupId = msg.attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID);
      if (groupId != null && !groupId.isBlank()) {
        return queueName + ":" + groupId;
      }
    }
    if (msg.attributesAsStrings() != null) {
      String groupId = msg.attributesAsStrings().get("MessageGroupId");
      if (groupId != null && !groupId.isBlank()) {
        return queueName + ":" + groupId;
      }
    }
    return queueName + ":" + resolveMessageId(msg);
  }

  private static String resolveMessageId(Message msg) {
    return (msg.messageId() != null && !msg.messageId().isBlank())
        ? msg.messageId()
        : Integer.toHexString(Objects.hashCode(msg.body()));
  }
}
