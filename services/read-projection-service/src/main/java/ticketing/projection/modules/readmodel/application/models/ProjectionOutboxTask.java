package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Durable post-commit publication/purge outbox task staged atomically inside MongoDB transactions
 * alongside inbox and materialized-view mutations (AUD-03).
 */
public record ProjectionOutboxTask(
    String taskId,
    TaskType taskType,
    String targetKey,
    long version,
    String payloadJson,
    UUID bookingId,
    long streamSequence,
    String eventType,
    Instant occurredAt,
    int attempts) {

  public enum TaskType {
    PUBLISH_PUBLIC_SNAPSHOT,
    PURGE_PUBLIC_SNAPSHOT,
    PUBLISH_BOOKING_EVENT
  }

  public ProjectionOutboxTask {
    Objects.requireNonNull(taskId, "taskId required");
    Objects.requireNonNull(taskType, "taskType required");
    Objects.requireNonNull(targetKey, "targetKey required");
    Objects.requireNonNull(payloadJson, "payloadJson required");
    Objects.requireNonNull(occurredAt, "occurredAt required");
  }

  public static ProjectionOutboxTask publishSnapshot(
      String taskId, String snapshotKey, long version, String payloadJson, Instant occurredAt) {
    return new ProjectionOutboxTask(
        taskId,
        TaskType.PUBLISH_PUBLIC_SNAPSHOT,
        snapshotKey,
        version,
        payloadJson,
        null,
        0L,
        "PublicSnapshotPublished",
        occurredAt,
        0);
  }

  public static ProjectionOutboxTask purgeSnapshot(
      String taskId, String snapshotKey, long version, Instant occurredAt) {
    return new ProjectionOutboxTask(
        taskId,
        TaskType.PURGE_PUBLIC_SNAPSHOT,
        snapshotKey,
        version,
        "{}",
        null,
        0L,
        "PublicSnapshotPurged",
        occurredAt,
        0);
  }

  public static ProjectionOutboxTask publishBookingEvent(String taskId, BookingStreamEvent event) {
    Objects.requireNonNull(event, "event required");
    return new ProjectionOutboxTask(
        taskId,
        TaskType.PUBLISH_BOOKING_EVENT,
        "booking:" + event.bookingId(),
        event.sequence(),
        event.payloadJson(),
        event.bookingId(),
        event.sequence(),
        event.eventType(),
        event.occurredAt(),
        0);
  }
}
