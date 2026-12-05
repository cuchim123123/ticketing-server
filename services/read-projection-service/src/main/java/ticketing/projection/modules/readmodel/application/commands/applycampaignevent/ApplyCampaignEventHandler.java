package ticketing.projection.modules.readmodel.application.commands.applycampaignevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;

/** Enforces O-11 PUBLIC -> RESTRICTED privacy barrier & generation-fenced public snapshot purge. */
public final class ApplyCampaignEventHandler {
  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;
  private final Clock clock;

  public ApplyCampaignEventHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ApplyCampaignEventResult handle(ApplyCampaignEventCommand command) {
    Objects.requireNonNull(command, "command required");
    long gen = store.activeGeneration();
    if (command.eventId() != null && !store.markEventProcessedOnce(command.eventId())) {
      return new ApplyCampaignEventResult(command.campaignId(), false, false, true, gen);
    }
    Instant now = clock.instant();
    String vis =
        command.visibility() == null
            ? "RESTRICTED"
            : command.visibility().trim().toUpperCase(Locale.ROOT);
    String snapKey = "campaign:" + command.campaignId();
    if ("RESTRICTED".equals(vis)) {
      store.recordPrivacyTombstone(command.campaignId(), command.revision(), now);
      snapshotStore.purgeWithPrivacyTombstone(snapKey, command.revision(), now);
      boolean applied =
          store.upsertCampaign(
              gen,
              new CampaignProjectionView(
                  command.campaignId(),
                  command.catalogEventId(),
                  command.name(),
                  vis,
                  command.status(),
                  command.revision(),
                  now));
      return new ApplyCampaignEventResult(command.campaignId(), applied, true, !applied, gen);
    }
    // PUBLIC visibility: reject if a RESTRICTED tombstone exists at >= revision!
    Long tombRev = store.findPrivacyTombstoneRevision(command.campaignId()).orElse(null);
    if (tombRev != null && command.revision() <= tombRev) {
      return new ApplyCampaignEventResult(command.campaignId(), false, false, true, gen);
    }
    if (tombRev != null && command.revision() > tombRev) {
      store.clearPrivacyTombstoneIfSuperseded(command.campaignId(), command.revision());
    }
    boolean applied =
        store.upsertCampaign(
            gen,
            new CampaignProjectionView(
                command.campaignId(),
                command.catalogEventId(),
                command.name(),
                vis,
                command.status(),
                command.revision(),
                now));
    if (applied) {
      snapshotStore.publishWithGenerationFence(
          snapKey,
          command.revision(),
          "{\"campaignId\":\""
              + command.campaignId()
              + "\",\"name\":\""
              + command.name().replace("\"", "")
              + "\",\"visibility\":\"PUBLIC\",\"revision\":"
              + command.revision()
              + "}",
          now);
    }
    return new ApplyCampaignEventResult(command.campaignId(), applied, false, !applied, gen);
  }
}
