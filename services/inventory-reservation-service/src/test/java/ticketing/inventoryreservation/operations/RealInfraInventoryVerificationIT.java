package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.inventoryreservation.modules.inventory.application.commands.commitreservation.CommitReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.finalizeguard.FinalizeGuardCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.releasereservation.ReleaseReservationCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.models.LaneStateSnapshot;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Real-infrastructure protocol verification against live 6-node Redis Cluster, DynamoDB Local, and
 * LocalStack SQS FIFO (Lua scripts, conservation, poison staging, Redis wipe recovery, and
 * two-instance ownership fencing). Enabled with {@code -Dticketing.realInfra=true}.
 */
@EnabledIfSystemProperty(named = "ticketing.realInfra", matches = "true")
final class RealInfraInventoryVerificationIT {

  @Test
  void realInfraLuaScriptsConservationPoisonStagingAndRedisWipeRecovery() {
    var clock = new RealInfraNodeStack.AdjustableClock(Instant.parse("2026-12-05T12:00:00Z"));
    try (RealInfraNodeStack node =
        new RealInfraNodeStack(
            "real-node-1#" + UUID.randomUUID().toString().substring(0, 8), clock, 60)) {
      assertTrue(node.luaExec.scriptLoadCount() >= 14, "All 14 Lua scripts must preload");

      UUID perfId = UUID.randomUUID();
      UUID catId = UUID.randomUUID();
      UUID campA = UUID.randomUUID();
      UUID campB = UUID.randomUUID();
      UUID offerA = UUID.randomUUID();
      UUID offerB = UUID.randomUUID();
      UUID offerPermit = UUID.randomUUID();
      Instant t0 = clock.instant();
      LaneKey lane0 = new LaneKey(perfId, 0);

      node.init.execute(new InitializeInventoryCommand("real-init", perfId, 1, Map.of(catId, 10)));
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-act-a",
              "ACTIVATE_POLICY",
              perfId,
              campA,
              RealInfraNodeStack.offer(
                  offerA, campA, perfId, catId, InventorySourceType.GENERAL, null, 4, 5, false, t0),
              null,
              null));
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-act-b",
              "ACTIVATE_POLICY",
              perfId,
              campB,
              RealInfraNodeStack.offer(
                  offerB, campB, perfId, catId, InventorySourceType.GENERAL, null, 4, 5, false, t0),
              null,
              null));
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-act-p",
              "ACTIVATE_POLICY",
              perfId,
              campA,
              RealInfraNodeStack.offer(
                  offerPermit,
                  campA,
                  perfId,
                  catId,
                  InventorySourceType.GENERAL,
                  null,
                  4,
                  5,
                  true,
                  t0),
              null,
              null));

      UUID buyer1 = UUID.randomUUID();
      InventoryDomainException dupEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  node.reserve.execute(
                      new ReserveInventoryCommand(
                          buyer1,
                          campA,
                          perfId,
                          "real-dup-basket",
                          List.of(
                              new RequestedItem(offerA, 1L, 3), new RequestedItem(offerA, 1L, 3)),
                          t0.plusSeconds(15),
                          null,
                          null)));
      assertEquals(InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED, dupEx.code());

      node.binding.execute(
          new ManageGrantBindingCommand("real-bind-1", perfId, 0, false, "real-permit-1"));
      ReserveInventoryResult rA =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  buyer1,
                  campA,
                  perfId,
                  "real-res-a",
                  List.of(new RequestedItem(offerPermit, 1L, 3)),
                  t0.plusSeconds(15),
                  "real-permit-1",
                  t0.plusSeconds(120)));
      assertEquals(ReserveOutcome.HELD, rA.outcome());
      node.commit.execute(
          new CommitReservationCommand("real-com-a", perfId, 0, rA.reservationId()));
      node.finalizeGuard.execute(
          new FinalizeGuardCommand("real-fg-a", perfId, 0, buyer1, rA.reservationId()));

      InventoryDomainException perfCeilEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  node.reserve.execute(
                      new ReserveInventoryCommand(
                          buyer1,
                          campB,
                          perfId,
                          "real-res-b-fail",
                          List.of(new RequestedItem(offerB, 1L, 3)),
                          t0.plusSeconds(15),
                          null,
                          null)));
      assertEquals(InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED, perfCeilEx.code());

      ReserveInventoryResult rB =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  buyer1,
                  campB,
                  perfId,
                  "real-res-b-ok",
                  List.of(new RequestedItem(offerB, 1L, 2)),
                  t0.plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, rB.outcome());

      node.drainAll(50);
      assertTrue(node.journal.listPoisonMessages(lane0).isEmpty());
      LaneStateSnapshot beforeCrash = node.engine.snapshotLane(lane0).orElseThrow();
      assertEquals(5, beforeCrash.categoryBuckets().get(catId).generalAvailable());
      assertEquals(3, beforeCrash.categoryBuckets().get(catId).sold());
      assertEquals(2, beforeCrash.categoryBuckets().get(catId).held());
      assertEquals(
          beforeCrash.sequence(),
          node.journal.getOrInitCheckpoint(lane0, 1L, clock.instant()).lastAppliedSeq());

      node.wipeLaneKeysInRealRedis(lane0);
      clock.advanceSeconds(70);
      long recStartNanos = System.nanoTime();
      RecoverLaneResult recovered =
          node.recover.execute(
              new RecoverLaneCommand(perfId, 0, node.ownership.ownerInstanceId(), 60));
      double recoveryMs = (System.nanoTime() - recStartNanos) / 1_000_000.0;
      System.out.printf(
          "REAL_INFRA_RECOVERY: oldEpoch=%d newEpoch=%d sealedSeq=%d state=%s durationMs=%.2f%n",
          recovered.oldEpoch(),
          recovered.newEpoch(),
          recovered.sealedThroughSeq(),
          recovered.finalState(),
          recoveryMs);
      assertEquals(LaneLifecycleState.ACTIVE, recovered.finalState());
      assertEquals(2L, recovered.newEpoch());

      LaneStateSnapshot rebuilt = node.engine.snapshotLane(lane0).orElseThrow();
      assertEquals(5, rebuilt.categoryBuckets().get(catId).generalAvailable());
      assertEquals(3, rebuilt.categoryBuckets().get(catId).sold());
      assertEquals(2, rebuilt.categoryBuckets().get(catId).held());
      assertEquals("CONSUMED:" + rA.reservationId(), rebuilt.permitBindings().get("real-permit-1"));
      assertEquals(rB.reservationId(), rebuilt.activeGuardsByCustomer().get(buyer1));

      // Verify multi-epoch idempotent replay on real Redis Cluster: rB (from epoch=1) replays
      // immediately as HELD in epoch=2 with original reservationId and checkoutDeadline!
      ReserveInventoryResult rBReplayEpoch2 =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  buyer1,
                  campB,
                  perfId,
                  "real-res-b-ok",
                  List.of(new RequestedItem(offerB, 1L, 2)),
                  clock.instant().plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, rBReplayEpoch2.outcome());
      assertTrue(rBReplayEpoch2.replayed());
      assertEquals(rB.reservationId(), rBReplayEpoch2.reservationId());
      assertEquals(rB.checkoutDeadline(), rBReplayEpoch2.checkoutDeadline());

      // Verify authoritative Lua policy version bump + closed-campaign dedicated release -> GENERAL
      UUID campDed = UUID.randomUUID();
      UUID offerDed = UUID.randomUUID();
      var dedV1 =
          RealInfraNodeStack.offer(
              offerDed,
              campDed,
              perfId,
              catId,
              InventorySourceType.DEDICATED,
              3,
              4,
              10,
              false,
              clock.instant());
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-prep-ded", "PREPARE_ALLOCATION", perfId, campDed, dedV1, 3, 3));
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-act-ded-v1", "ACTIVATE_POLICY", perfId, campDed, dedV1, null, null));
      UUID buyerDed = UUID.randomUUID();
      ReserveInventoryResult rDed =
          node.reserve.execute(
              new ReserveInventoryCommand(
                  buyerDed,
                  campDed,
                  perfId,
                  "real-res-ded",
                  List.of(new RequestedItem(offerDed, 1L, 1)),
                  clock.instant().plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, rDed.outcome());

      // Bump policy version 1 -> 2 on same epoch; stale v1 MUST be rejected by Lua, v2 succeeds!
      var dedV2 =
          new ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy(
              dedV1.offerId(),
              dedV1.campaignId(),
              dedV1.performanceId(),
              dedV1.categoryId(),
              2L,
              dedV1.priceMinorUnits(),
              dedV1.currency(),
              dedV1.sourceType(),
              dedV1.quantityCap(),
              dedV1.startsAt(),
              dedV1.endsAt(),
              dedV1.lastSellableAt(),
              dedV1.checkInClosesAt(),
              dedV1.checkoutDurationSeconds(),
              dedV1.customerLimit(),
              dedV1.performanceCustomerLimit(),
              dedV1.requiresPermit(),
              true);
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-act-ded-v2", "ACTIVATE_POLICY", perfId, campDed, dedV2, null, null));
      InventoryDomainException staleVerEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  node.reserve.execute(
                      new ReserveInventoryCommand(
                          UUID.randomUUID(),
                          campDed,
                          perfId,
                          "real-res-ded-stale-v1",
                          List.of(new RequestedItem(offerDed, 1L, 1)),
                          clock.instant().plusSeconds(15),
                          null,
                          null)));
      assertEquals(InventoryErrorCode.STALE_OFFER_VERSION, staleVerEx.code());

      // Close campDed (reclaims remaining 2 dedicated -> general), then release rDed (1 held):
      // Lua reads :policies directly and MUST return released stock to GENERAL (not closed
      // dedicated)!
      node.policy.execute(
          new ConfigurePolicyCommand(
              "real-close-ded", "CLOSE_CAMPAIGN", perfId, campDed, null, null, null));
      node.release.execute(
          new ReleaseReservationCommand(
              "real-rel-ded-after-close", perfId, 0, rDed.reservationId(), "auth-ded-1", true));
      LaneStateSnapshot afterCloseRel = node.engine.snapshotLane(lane0).orElseThrow();
      assertEquals(
          0,
          afterCloseRel
              .categoryBuckets()
              .get(catId)
              .dedicatedAvailableByOffer()
              .getOrDefault(offerDed, 0),
          "Closed dedicated offer must remain 0 after releasing held reservation");
      assertEquals(5, afterCloseRel.categoryBuckets().get(catId).generalAvailable());
      node.drainAll(30);

      UUID poisonPerf = UUID.randomUUID();
      LaneKey poisonLane = new LaneKey(poisonPerf, 0);
      node.init.execute(
          new InitializeInventoryCommand("poison-init", poisonPerf, 1, Map.of(catId, 5)));
      node.drainAll(20);
      String qUrl =
          node.sqs
              .getQueueUrl(
                  GetQueueUrlRequest.builder()
                      .queueName(RealInfraNodeStack.PERSISTENCE_QUEUE)
                      .build())
              .queueUrl();
      node.sqs.sendMessage(
          SendMessageRequest.builder()
              .queueUrl(qUrl)
              .messageGroupId(poisonLane.fifoGroupId())
              .messageDeduplicationId("malformed-" + UUID.randomUUID())
              .messageBody("{invalid-json-payload-for-poison-test")
              .build());
      node.drainAll(20);
      List<PoisonRecord> poisons = node.journal.listPoisonMessages(poisonLane);
      assertEquals(1, poisons.size());
      assertEquals("{invalid-json-payload-for-poison-test", poisons.getFirst().rawPayload());
      assertEquals(
          LaneLifecycleState.QUARANTINED,
          node.journal.findLeaseFresh(poisonLane).orElseThrow().state());
    }
  }

  @Test
  void realInfraTwoInstancesOwnershipFencingAndFailoverHandover() {
    var sharedClock = new RealInfraNodeStack.AdjustableClock(Instant.parse("2026-12-05T13:00:00Z"));
    try (RealInfraNodeStack nodeA =
            new RealInfraNodeStack(
                "node-alpha#" + UUID.randomUUID().toString().substring(0, 8), sharedClock, 30);
        RealInfraNodeStack nodeB =
            new RealInfraNodeStack(
                "node-beta#" + UUID.randomUUID().toString().substring(0, 8), sharedClock, 30)) {
      UUID perfId = UUID.randomUUID();
      UUID catId = UUID.randomUUID();
      UUID campId = UUID.randomUUID();
      UUID offerId = UUID.randomUUID();
      Instant t0 = sharedClock.instant();

      nodeA.init.execute(new InitializeInventoryCommand("mi-init", perfId, 1, Map.of(catId, 20)));
      nodeA.policy.execute(
          new ConfigurePolicyCommand(
              "mi-act",
              "ACTIVATE_POLICY",
              perfId,
              campId,
              RealInfraNodeStack.offer(
                  offerId,
                  campId,
                  perfId,
                  catId,
                  InventorySourceType.GENERAL,
                  null,
                  4,
                  8,
                  false,
                  t0),
              null,
              null));

      ReserveInventoryResult resA =
          nodeA.reserve.execute(
              new ReserveInventoryCommand(
                  UUID.randomUUID(),
                  campId,
                  perfId,
                  "mi-a-1",
                  List.of(new RequestedItem(offerId, 1L, 1)),
                  t0.plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, resA.outcome());

      InventoryDomainException nonOwnerEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  nodeB.reserve.execute(
                      new ReserveInventoryCommand(
                          UUID.randomUUID(),
                          campId,
                          perfId,
                          "mi-b-blocked",
                          List.of(new RequestedItem(offerId, 1L, 1)),
                          t0.plusSeconds(15),
                          null,
                          null)));
      assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, nonOwnerEx.code());

      nodeA.drainAll(30);
      sharedClock.advanceSeconds(40);
      RecoverLaneResult handover =
          nodeB.recover.execute(
              new RecoverLaneCommand(perfId, 0, nodeB.ownership.ownerInstanceId(), 60));
      assertEquals(LaneLifecycleState.ACTIVE, handover.finalState());
      assertEquals(2L, handover.newEpoch());

      InventoryDomainException staleAEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  nodeA.reserve.execute(
                      new ReserveInventoryCommand(
                          UUID.randomUUID(),
                          campId,
                          perfId,
                          "mi-a-stale",
                          List.of(new RequestedItem(offerId, 1L, 1)),
                          sharedClock.instant().plusSeconds(15),
                          null,
                          null)));
      assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, staleAEx.code());

      ReserveInventoryResult resB =
          nodeB.reserve.execute(
              new ReserveInventoryCommand(
                  UUID.randomUUID(),
                  campId,
                  perfId,
                  "mi-b-epoch2",
                  List.of(new RequestedItem(offerId, 1L, 1)),
                  sharedClock.instant().plusSeconds(15),
                  null,
                  null));
      assertEquals(ReserveOutcome.HELD, resB.outcome());
      assertEquals(2L, resB.epoch());
      nodeB.drainAll(30);
    }
  }
}
