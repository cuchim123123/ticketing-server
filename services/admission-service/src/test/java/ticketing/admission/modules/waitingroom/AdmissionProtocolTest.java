package ticketing.admission.modules.waitingroom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.infrastructure.crypto.EcdsaGrantEvidenceSigner;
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

    // Per-campaign AIMD isolation: congestion in campA does not shrink campB
    UUID campA = UUID.randomUUID();
    UUID campB = UUID.randomUUID();
    assertEquals(
        10,
        ctrl.computePermittedGrants(campA, new CapacitySignals(now, 400, 8, 100, 0, false), now));
    assertEquals(
        24,
        ctrl.computePermittedGrants(campB, new CapacitySignals(now, 50, 0, 100, 0, false), now));
  }

  @Test
  void ecdsaGrantEvidenceSignerSupportsPersistentKeysRotationAndFailFastOutsideTest()
      throws Exception {
    assertThrows(
        IllegalStateException.class,
        () -> new EcdsaGrantEvidenceSigner("k1", "", "", Map.of(), false));

    KeyPairGenerator gen = KeyPairGenerator.getInstance("EC");
    gen.initialize(256);
    KeyPair kp1 = gen.generateKeyPair();
    KeyPair kp2 = gen.generateKeyPair();
    String priv1 =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getEncoder().encodeToString(kp1.getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----";
    String pub1 =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(kp1.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    String priv2 =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getEncoder().encodeToString(kp2.getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----";
    String pub2 =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(kp2.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";

    Instant now = Instant.parse("2026-12-01T10:00:00Z");
    EcdsaGrantEvidenceSigner pod1 =
        new EcdsaGrantEvidenceSigner("adm-k1", priv1, pub1, Map.of(), false);
    String jwsFromK1 =
        pod1.signBindingEvidence(
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            0,
            1L,
            now.plusSeconds(120));

    // After restart & rotation to adm-k2 with adm-k1 retained in verification ring:
    EcdsaGrantEvidenceSigner rotatedPod =
        new EcdsaGrantEvidenceSigner("adm-k2", priv2, pub2, Map.of("adm-k1", pub1), false);
    assertTrue(rotatedPod.verifyBindingEvidence(jwsFromK1, now.plusSeconds(10)).isPresent());
    assertTrue(rotatedPod.verifyBindingEvidence(jwsFromK1, now.plusSeconds(121)).isEmpty());

    String jwsFromK2 =
        rotatedPod.signBindingEvidence(
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            1,
            2L,
            now.plusSeconds(120));
    assertTrue(rotatedPod.verifyBindingEvidence(jwsFromK2, now.plusSeconds(10)).isPresent());
  }
}
