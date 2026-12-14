package ticketing.projection.modules.readmodel.application.commands.executeshadowrebuild;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;

/**
 * Shadow-generation projection rebuild coordinator: populates a fresh shadow generation from
 * authoritative snapshot export, replays concurrent delta events (strictly honoring PUBLIC ->
 * RESTRICTED privacy barriers), preserves unrebuilt availability and booking collections across
 * generations, updates generation-fenced public snapshots, and atomically cuts over
 * activeGeneration without disrupting live queries.
 */
public final class ExecuteShadowRebuildHandler {
  private final ProjectionStorePort store;
  private final PublicSnapshotStorePort snapshotStore;
  private final Clock clock;

  public ExecuteShadowRebuildHandler(
      ProjectionStorePort store, PublicSnapshotStorePort snapshotStore, Clock clock) {
    this.store = Objects.requireNonNull(store, "store required");
    this.snapshotStore = Objects.requireNonNull(snapshotStore, "snapshotStore required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ExecuteShadowRebuildResult handle(ExecuteShadowRebuildCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();
    long previousGen = store.activeGeneration();
    long shadowGen = store.allocateShadowGeneration();
    boolean cutoverCompleted = false;
    try {
      for (EventListingView e : command.baselineEvents()) {
        store.upsertEventListing(shadowGen, e);
      }
      int purged = 0;
      for (CampaignProjectionView c : command.baselineCampaigns()) {
        if ("RESTRICTED".equalsIgnoreCase(c.visibility())) {
          store.recordPrivacyTombstone(c.campaignId(), c.revision(), now);
          snapshotStore.purgeWithPrivacyTombstone("campaign:" + c.campaignId(), c.revision(), now);
          purged++;
        }
        store.upsertCampaign(shadowGen, c);
      }
      // Replay concurrent delta events captured while shadow generation was populating!
      for (CampaignProjectionView delta : command.concurrentDeltaCampaigns()) {
        if ("RESTRICTED".equalsIgnoreCase(delta.visibility())) {
          store.recordPrivacyTombstone(delta.campaignId(), delta.revision(), now);
          snapshotStore.purgeWithPrivacyTombstone(
              "campaign:" + delta.campaignId(), delta.revision(), now);
          purged++;
        }
        store.upsertCampaign(shadowGen, delta);
      }

      // Carry forward live availability & customer booking projections so cutover never drops them!
      store.copyUnrebuiltCollections(previousGen, shadowGen);

      store.cutoverActiveGeneration(shadowGen);
      cutoverCompleted = true;
      int publicEvents = store.listPublicEvents(shadowGen).size();
      int publicCampaigns = store.listPublicCampaigns(shadowGen).size();
      snapshotStore.publishWithGenerationFence(
          "catalog:public",
          shadowGen,
          "{\"generation\":"
              + shadowGen
              + ",\"publicEvents\":"
              + publicEvents
              + ",\"publicCampaigns\":"
              + publicCampaigns
              + "}",
          now);
      return new ExecuteShadowRebuildResult(
          previousGen, shadowGen, publicEvents, publicCampaigns, purged);
    } finally {
      if (!cutoverCompleted) {
        store.abortShadowGeneration(shadowGen);
      }
    }
  }
}
