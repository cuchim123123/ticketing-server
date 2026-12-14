package ticketing.projection.modules.readmodel.application.commands.applycampaignevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionMetricsPort;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;

/**
 * Enforces O-11 PUBLIC -> RESTRICTED privacy barrier with atomic MongoDB inbox/tombstone/outbox
 * commit and post-commit S3/Redis snapshot execution with durable retry on failure (AUD-03/13).
 */
public final class ApplyCampaignEventHandler {
  private static final int MAX_OUTBOX_ATTEMPTS = 50;

  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;
  private final ProjectionMetricsPort metrics;
  private final Clock clock;

  public ApplyCampaignEventHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    this(store, snapshotStore, ProjectionMetricsPort.NOOP, clock);
  }

  public ApplyCampaignEventHandler(
      ProjectionStorePort store,
      PublicSnapshotStorePort snapshotStore,
      ProjectionMetricsPort metrics,
      Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
    this.metrics = metrics == null ? ProjectionMetricsPort.NOOP : metrics;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  private record TxOutcome(ApplyCampaignEventResult result, ProjectionOutboxTask stagedTask) {}

  public ApplyCampaignEventResult handle(ApplyCampaignEventCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    String vis =
        command.visibility() == null
            ? "RESTRICTED"
            : command.visibility().trim().toUpperCase(Locale.ROOT);
    String snapKey = "campaign:" + command.campaignId();

    TxOutcome txOutcome =
        store.executeAtomically(
            () -> {
              long gen = store.activeGeneration();
              if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
                return new TxOutcome(
                    new ApplyCampaignEventResult(command.campaignId(), false, false, true, gen),
                    null);
              }
              if ("RESTRICTED".equals(vis)) {
                store.recordPrivacyTombstone(command.campaignId(), command.revision(), now);
                CampaignProjectionView restrictedView =
                    new CampaignProjectionView(
                        command.campaignId(),
                        command.catalogEventId(),
                        command.name(),
                        vis,
                        command.status(),
                        command.revision(),
                        now);
                boolean applied = store.upsertCampaign(gen, restrictedView);
                store
                    .activeShadowGeneration()
                    .filter(shadowGen -> shadowGen != gen)
                    .ifPresent(shadowGen -> store.upsertCampaign(shadowGen, restrictedView));
                ProjectionOutboxTask task =
                    ProjectionOutboxTask.purgeSnapshot(
                        "purge-camp:" + command.campaignId() + ":" + command.revision(),
                        snapKey,
                        command.revision(),
                        now);
                store.enqueueOutboxTask(task);
                return new TxOutcome(
                    new ApplyCampaignEventResult(
                        command.campaignId(), applied, true, !applied, gen),
                    task);
              }

              Long tombRev = store.findPrivacyTombstoneRevision(command.campaignId()).orElse(null);
              if (tombRev != null && command.revision() <= tombRev) {
                return new TxOutcome(
                    new ApplyCampaignEventResult(command.campaignId(), false, false, true, gen),
                    null);
              }
              if (tombRev != null && command.revision() > tombRev) {
                store.clearPrivacyTombstoneIfSuperseded(command.campaignId(), command.revision());
              }
              CampaignProjectionView publicView =
                  new CampaignProjectionView(
                      command.campaignId(),
                      command.catalogEventId(),
                      command.name(),
                      vis,
                      command.status(),
                      command.revision(),
                      now);
              boolean applied = store.upsertCampaign(gen, publicView);
              store
                  .activeShadowGeneration()
                  .filter(shadowGen -> shadowGen != gen)
                  .ifPresent(shadowGen -> store.upsertCampaign(shadowGen, publicView));
              ProjectionOutboxTask task = null;
              if (applied) {
                String payload =
                    "{\"campaignId\":\""
                        + command.campaignId()
                        + "\",\"name\":\""
                        + escapeJson(command.name())
                        + "\",\"visibility\":\"PUBLIC\",\"revision\":"
                        + command.revision()
                        + "}";
                task =
                    ProjectionOutboxTask.publishSnapshot(
                        "pub-camp:" + command.campaignId() + ":" + command.revision(),
                        snapKey,
                        command.revision(),
                        payload,
                        now);
                store.enqueueOutboxTask(task);
              }
              return new TxOutcome(
                  new ApplyCampaignEventResult(command.campaignId(), applied, false, !applied, gen),
                  task);
            });

    if (txOutcome.stagedTask() != null) {
      executeStagedTaskBestEffort(txOutcome.stagedTask(), now);
    }
    return txOutcome.result();
  }

  private void executeStagedTaskBestEffort(ProjectionOutboxTask task, Instant now) {
    try {
      if (task.taskType() == ProjectionOutboxTask.TaskType.PURGE_PUBLIC_SNAPSHOT) {
        snapshotStore.purgeWithPrivacyTombstone(
            task.targetKey(), task.version(), task.occurredAt());
      } else {
        snapshotStore.publishWithGenerationFence(
            task.targetKey(), task.version(), task.payloadJson(), task.occurredAt());
      }
      store.markOutboxTaskCompleted(task.taskId());
    } catch (RuntimeException ex) {
      if (task.taskType() == ProjectionOutboxTask.TaskType.PURGE_PUBLIC_SNAPSHOT) {
        metrics.incrementPrivacyPurgeFailure();
      }
      store.recordOutboxTaskFailure(task.taskId(), ex.getMessage(), now, MAX_OUTBOX_ATTEMPTS);
    }
  }

  static String escapeJson(String input) {
    if (input == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder(input.length() + 8);
    for (int i = 0; i < input.length(); i++) {
      char c = input.charAt(i);
      switch (c) {
        case '"' -> sb.append("\\\"");
        case '\\' -> sb.append("\\\\");
        case '\b' -> sb.append("\\b");
        case '\f' -> sb.append("\\f");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        default -> {
          if (c < 0x20) {
            sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
        }
      }
    }
    return sb.toString();
  }
}
