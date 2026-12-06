package ticketing.projection.modules.readmodel.infrastructure.workers;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionMetricsPort;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;

/**
 * Durable post-commit outbox relay retrying S3/Redis public snapshot publications, privacy purges,
 * and Redis Pub/Sub realtime SSE broadcasts staged inside MongoDB transactions (AUD-03).
 */
public final class ProjectionPublicationRelayWorker {
  static final int MAX_ATTEMPTS = 50;
  private static final int LEASE_SECONDS = 30;
  private static final Logger LOGGER =
      LoggerFactory.getLogger(ProjectionPublicationRelayWorker.class);

  private final boolean enabled;
  private final String ownerId;
  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;
  private final RealtimeBrokerPort realtimeBroker;
  private final ProjectionMetricsPort metrics;
  private final Clock clock;
  private final ScheduledThreadPoolExecutor executor;

  public ProjectionPublicationRelayWorker(
      boolean enabled,
      ProjectionStorePort store,
      PublicSnapshotStorePort snapshotStore,
      RealtimeBrokerPort realtimeBroker,
      ProjectionMetricsPort metrics,
      Clock clock) {
    this.enabled = enabled;
    this.ownerId = "proj-relay-" + UUID.randomUUID().toString().substring(0, 8);
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
    this.realtimeBroker = Objects.requireNonNull(realtimeBroker, "realtimeBroker required");
    this.metrics = metrics == null ? ProjectionMetricsPort.NOOP : metrics;
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.executor = new ScheduledThreadPoolExecutor(1, new RelayThreadFactory());
    this.executor.setRemoveOnCancelPolicy(true);
  }

  @PostConstruct
  public void start() {
    if (!enabled) {
      return;
    }
    executor.scheduleWithFixedDelay(this::runRelayStep, 250L, 250L, TimeUnit.MILLISECONDS);
    LOGGER.info("ProjectionPublicationRelayWorker started (owner={})", ownerId);
  }

  @PreDestroy
  public void stop() {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(5L, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }

  public int runRelayStep() {
    int completed = 0;
    try {
      Instant now = clock.instant();
      List<ProjectionOutboxTask> tasks =
          store.claimPendingOutboxTasks(ownerId, now, LEASE_SECONDS, 50);
      for (ProjectionOutboxTask task : tasks) {
        try {
          executeTask(task);
          store.markOutboxTaskCompleted(task.taskId());
          completed++;
        } catch (RuntimeException ex) {
          if (task.taskType() == ProjectionOutboxTask.TaskType.PURGE_PUBLIC_SNAPSHOT) {
            metrics.incrementPrivacyPurgeFailure();
          }
          store.recordOutboxTaskFailure(
              task.taskId(), ex.getMessage(), clock.instant(), MAX_ATTEMPTS);
          LOGGER.warn(
              "Projection outbox task failed id={} type={} key={} attempt={}: {}",
              task.taskId(),
              task.taskType(),
              task.targetKey(),
              task.attempts() + 1,
              ex.getMessage());
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("Projection outbox relay cycle error: {}", ex.getMessage());
    }
    return completed;
  }

  private void executeTask(ProjectionOutboxTask task) {
    switch (task.taskType()) {
      case PUBLISH_PUBLIC_SNAPSHOT ->
          snapshotStore.publishWithGenerationFence(
              task.targetKey(), task.version(), task.payloadJson(), task.occurredAt());
      case PURGE_PUBLIC_SNAPSHOT ->
          snapshotStore.purgeWithPrivacyTombstone(
              task.targetKey(), task.version(), task.occurredAt());
      case PUBLISH_BOOKING_EVENT ->
          realtimeBroker.publish(
              new BookingStreamEvent(
                  task.streamSequence(),
                  task.bookingId(),
                  task.eventType(),
                  task.payloadJson(),
                  task.occurredAt()));
    }
  }

  private static final class RelayThreadFactory implements ThreadFactory {
    @Override
    public Thread newThread(Runnable runnable) {
      Thread t = new Thread(runnable, "projection-outbox-relay");
      t.setDaemon(true);
      return t;
    }
  }
}
