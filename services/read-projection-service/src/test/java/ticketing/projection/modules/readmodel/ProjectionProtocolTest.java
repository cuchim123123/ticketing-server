package ticketing.projection.modules.readmodel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import ticketing.projection.modules.readmodel.domain.policies.OfferAvailabilityPolicy;
import ticketing.projection.modules.readmodel.domain.valueobjects.LaneOfferStock;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;

final class ProjectionProtocolTest {
  @Test
  void computesExactPerOfferAvailabilityAndRejectsStaleGenerationSnapshotRegressions() {
    OfferAvailabilityPolicy policy = new OfferAvailabilityPolicy();
    // Lane 0: stock=100, quota=40 -> 40; Lane 1: stock=25, quota=40 -> 25; Lane 2: stock=30,
    // uncapped -> 30
    int capped =
        policy.computeOfferAvailable(
            List.of(
                new LaneOfferStock(0, 100, 40),
                new LaneOfferStock(1, 25, 40),
                new LaneOfferStock(2, 30, null)));
    assertEquals(95, capped);

    // Uncapped general offer uses full available stock per lane
    int uncapped =
        policy.computeOfferAvailable(
            List.of(new LaneOfferStock(0, 100, null), new LaneOfferStock(1, 25, null)));
    assertEquals(125, uncapped);

    // Generation-fenced public snapshot store prevents stale writer regression (O-11)
    GenerationFencedPublicSnapshotStore snapStore = new GenerationFencedPublicSnapshotStore();
    Instant now = Instant.parse("2026-12-01T10:00:00Z");
    assertTrue(snapStore.publishWithGenerationFence("snap:1", 5L, "{\"v\":5}", now));
    assertFalse(snapStore.publishWithGenerationFence("snap:1", 4L, "{\"v\":4}", now));
    assertFalse(snapStore.publishWithGenerationFence("snap:1", 5L, "{\"v\":5}", now));
    assertEquals(5L, snapStore.findSnapshot("snap:1").orElseThrow().generation());

    // Privacy purge tombstone blocks stale older PUBLIC snapshot resurrection
    assertTrue(snapStore.purgeWithPrivacyTombstone("snap:1", 6L, now));
    assertTrue(snapStore.findSnapshot("snap:1").orElseThrow().purged());
    assertFalse(snapStore.publishWithGenerationFence("snap:1", 6L, "{\"v\":6}", now));
    // Strictly higher generation supersedes privacy tombstone cleanly
    assertTrue(snapStore.publishWithGenerationFence("snap:1", 7L, "{\"v\":7}", now));
    assertFalse(snapStore.findSnapshot("snap:1").orElseThrow().purged());
  }
}
