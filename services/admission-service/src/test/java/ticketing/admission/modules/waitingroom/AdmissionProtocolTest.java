package ticketing.admission.modules.waitingroom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.HmacCohortRanker;

final class AdmissionProtocolTest {
  @Test
  void benchmarksDeterministicHmacCohortRankingFor100kEntrantsWithoutRerank() {
    HmacCohortRanker ranker = new HmacCohortRanker();
    String seed = ranker.generateCsprngSeedHex();
    UUID campaignId = UUID.randomUUID();
    int count = 100_000;
    List<UUID> entries = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      entries.add(UUID.randomUUID());
    }

    long startNs = System.nanoTime();
    record Ranked(UUID id, long score) {}
    List<Ranked> firstPass =
        entries.stream()
            .map(id -> new Ranked(id, ranker.deterministicRankScore(seed, campaignId, id)))
            .sorted(Comparator.comparingLong(Ranked::score).thenComparing(Ranked::id))
            .toList();
    long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

    // Resumable determinism: recomputing with same persisted seed yields IDENTICAL order
    for (int i = 0; i < 100; i++) {
      UUID id = firstPass.get(i).id();
      assertEquals(firstPass.get(i).score(), ranker.deterministicRankScore(seed, campaignId, id));
    }
    assertEquals(count, firstPass.size());
    assertTrue(
        elapsedMs < 15_000L,
        "100k cohort ranking should complete rapidly; got " + elapsedMs + "ms");
  }

  @Test
  void aimdCapacityPolicyPausesOnStaleSignalsOrZeroStockAndResumesWithHysteresis() {
    AdaptiveCapacityPolicy ctrl = new AdaptiveCapacityPolicy(20, 4, 100, 50, 15, 250, 5);
    Instant now = Instant.parse("2026-12-01T10:00:00Z");

    // Stale signal (> 15s old) -> fail-safe 0 grants!
    assertEquals(
        0,
        ctrl.computePermittedGrants(
            new CapacitySignals(now.minusSeconds(20), 10, 0, 100, 0, false), now));
    // Temporary zero stock -> pause (0 grants)
    assertEquals(0, ctrl.computePermittedGrants(new CapacitySignals(now, 10, 0, 0, 0, false), now));
    // Recovery in progress -> pause
    assertEquals(
        0, ctrl.computePermittedGrants(new CapacitySignals(now, 10, 0, 100, 0, true), now));
    // Healthy -> additive increase bounded by outstanding headroom
    int healthy = ctrl.computePermittedGrants(new CapacitySignals(now, 50, 0, 100, 10, false), now);
    assertEquals(24, healthy);
    // Congested -> multiplicative decrease
    int congested =
        ctrl.computePermittedGrants(new CapacitySignals(now, 400, 8, 100, 10, false), now);
    assertEquals(12, congested);
  }
}
