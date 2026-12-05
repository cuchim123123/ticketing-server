package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ticketing.inventoryreservation.modules.inventory.application.models.JournalCheckpoint;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationBatch;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.MutationRecord;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.ReservationSnapshot;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;

/**
 * Independent business-invariant verifier that re-computes all inventory conservation, quota,
 * customer allowance, guard, hash-chain, and cross-lane totals from scratch without relying on
 * production validation helpers.
 */
final class IndependentInventoryInvariantVerifier {
  private IndependentInventoryInvariantVerifier() {}

  static void assertLaneConserved(LaneStateSnapshot snap) {
    for (Map.Entry<UUID, CategoryBucket> entry : snap.categoryBuckets().entrySet()) {
      CategoryBucket b = entry.getValue();
      int c = b.effectiveCapacity();
      int g = b.generalAvailable();
      int h = b.held();
      int s = b.sold();
      int x = b.retired();
      int t = b.inTransit();
      int dedSum = 0;
      for (Map.Entry<UUID, Integer> d : b.dedicatedAvailableByOffer().entrySet()) {
        assertTrue(
            d.getValue() >= 0,
            () -> "Negative dedicated stock on offer " + d.getKey() + ": " + d.getValue());
        dedSum += d.getValue();
      }
      assertTrue(c >= 0, () -> "Negative effectiveCapacity: " + c);
      assertTrue(g >= 0, () -> "Negative generalAvailable: " + g);
      assertTrue(h >= 0, () -> "Negative held: " + h);
      assertTrue(s >= 0, () -> "Negative sold: " + s);
      assertTrue(x >= 0, () -> "Negative retired: " + x);
      assertTrue(t >= 0, () -> "Negative inTransit: " + t);
      int lhs = g + dedSum + h + s + x + t;
      int totalDed = dedSum;
      assertEquals(
          c,
          lhs,
          () ->
              "Conservation violated on lane "
                  + snap.laneKey().fifoGroupId()
                  + " category "
                  + b.categoryId()
                  + ": C="
                  + c
                  + " != G("
                  + g
                  + ")+D("
                  + totalDed
                  + ")+H("
                  + h
                  + ")+S("
                  + s
                  + ")+X("
                  + x
                  + ")+T("
                  + t
                  + ")");
    }
    for (Map.Entry<UUID, Integer> q : snap.remainingQuotaByOffer().entrySet()) {
      assertTrue(
          q.getValue() >= 0,
          () -> "Negative remaining quota on offer " + q.getKey() + ": " + q.getValue());
    }
    // Verify customer allowances are non-negative and bounded by active offer policies
    Map<UUID, Integer> maxCampLimitByCamp = new LinkedHashMap<>();
    int maxPerfLimit = Integer.MAX_VALUE;
    for (OfferPolicy p : snap.offerPolicies().values()) {
      maxCampLimitByCamp.merge(p.campaignId(), p.customerLimit(), Math::max);
      maxPerfLimit =
          maxPerfLimit == Integer.MAX_VALUE
              ? p.performanceCustomerLimit()
              : Math.max(maxPerfLimit, p.performanceCustomerLimit());
    }
    for (Map.Entry<String, Integer> a : snap.customerAllowanceUsed().entrySet()) {
      assertTrue(
          a.getValue() >= 0,
          () -> "Negative customer allowance for " + a.getKey() + ": " + a.getValue());
      if (a.getKey().startsWith("PERF:") && maxPerfLimit != Integer.MAX_VALUE) {
        int limit = maxPerfLimit;
        assertTrue(
            a.getValue() <= limit,
            () ->
                "Performance customer ceiling violated for "
                    + a.getKey()
                    + ": used="
                    + a.getValue()
                    + " > limit="
                    + limit);
      } else if (a.getKey().contains(":")) {
        UUID campId = UUID.fromString(a.getKey().substring(0, a.getKey().indexOf(':')));
        Integer campLimit = maxCampLimitByCamp.get(campId);
        if (campLimit != null) {
          assertTrue(
              a.getValue() <= campLimit,
              () ->
                  "Campaign customer ceiling violated for "
                      + a.getKey()
                      + ": used="
                      + a.getValue()
                      + " > limit="
                      + campLimit);
        }
      }
    }
  }

  static void assertPerformanceConservedAcrossLanes(
      InMemoryLuaLaneEngine engine,
      UUID performanceId,
      int laneCount,
      Map<UUID, Integer> expectedTotalCapacityByCategory) {
    Map<UUID, Integer> actualTotalCapacity = new LinkedHashMap<>();
    for (int lane = 0; lane < laneCount; lane++) {
      LaneStateSnapshot snap = engine.snapshotLane(new LaneKey(performanceId, lane)).orElseThrow();
      assertLaneConserved(snap);
      for (CategoryBucket b : snap.categoryBuckets().values()) {
        actualTotalCapacity.merge(b.categoryId(), b.effectiveCapacity(), Integer::sum);
      }
    }
    for (Map.Entry<UUID, Integer> exp : expectedTotalCapacityByCategory.entrySet()) {
      assertEquals(
          exp.getValue(),
          actualTotalCapacity.getOrDefault(exp.getKey(), 0),
          () -> "Total cross-lane capacity drift for category " + exp.getKey());
    }
  }

  static void assertJournalChainAndCheckpointExact(
      InMemoryInventoryJournalStore journal, LaneKey laneKey, long epoch, JournalCheckpoint cp) {
    List<MutationBatch> batches = journal.listJournalBatches(laneKey, epoch);
    long expectedSeq = 1L;
    String expectedHash = "GENESIS";
    for (MutationBatch b : batches) {
      assertEquals(epoch, b.epoch());
      assertEquals(laneKey, b.laneKey());
      assertEquals(expectedSeq, b.fromSeq(), "Journal sequence gap detected");
      assertEquals(expectedHash, b.priorHash(), "Journal priorHash discontinuity");
      StringBuilder payloadSeed = new StringBuilder();
      for (MutationRecord r : b.records()) {
        assertEquals(expectedSeq, r.sequence());
        assertEquals(expectedHash, r.priorHash());
        String expectedEnd =
            sha1Hex(r.priorHash() + "|" + r.epoch() + "|" + r.sequence() + "|" + r.payloadHash());
        assertEquals(
            expectedEnd, r.endHash(), "Record SHA-1 chain hash mismatch at seq=" + r.sequence());
        payloadSeed
            .append(r.sequence())
            .append(':')
            .append(r.payloadHash())
            .append(':')
            .append(r.endHash())
            .append('|');
        expectedHash = r.endHash();
        expectedSeq++;
      }
      assertEquals(expectedSeq - 1L, b.toSeq());
      assertEquals(expectedHash, b.endHash());
      assertEquals(sha256Hex(payloadSeed.toString()), b.payloadHash());
    }
    assertEquals(expectedSeq - 1L, cp.lastAppliedSeq(), "Checkpoint seq != journal tail");
    assertEquals(expectedHash, cp.lastAppliedHash(), "Checkpoint hash != journal tail hash");
  }

  static void assertReconstructedEqualsAuthoritative(
      LaneStateSnapshot beforeCrash, LaneStateSnapshot afterRecovery) {
    assertEquals(beforeCrash.categoryBuckets(), afterRecovery.categoryBuckets());
    assertEquals(beforeCrash.offerPolicies(), afterRecovery.offerPolicies());
    assertEquals(beforeCrash.remainingQuotaByOffer(), afterRecovery.remainingQuotaByOffer());
    assertEquals(beforeCrash.customerAllowanceUsed(), afterRecovery.customerAllowanceUsed());
    assertEquals(beforeCrash.activeGuardsByCustomer(), afterRecovery.activeGuardsByCustomer());
    assertEquals(beforeCrash.permitBindings(), afterRecovery.permitBindings());
    assertEquals(beforeCrash.reservations().keySet(), afterRecovery.reservations().keySet());
    for (Map.Entry<UUID, ReservationSnapshot> e : beforeCrash.reservations().entrySet()) {
      ReservationSnapshot recovered = afterRecovery.reservations().get(e.getKey());
      assertEquals(e.getValue().status(), recovered.status());
      assertEquals(e.getValue().lines(), recovered.lines());
      assertEquals(e.getValue().checkoutDeadline(), recovered.checkoutDeadline());
      assertEquals(e.getValue().permitBindingKey(), recovered.permitBindingKey());
    }
  }

  private static String sha1Hex(String input) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-1");
      return HexFormat.of().formatHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }

  private static String sha256Hex(String input) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }
}
