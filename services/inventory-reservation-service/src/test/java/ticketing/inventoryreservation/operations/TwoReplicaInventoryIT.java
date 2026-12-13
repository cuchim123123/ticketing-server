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
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Real-infrastructure two-replica verification against live Redis Cluster, DynamoDB Local, S3, and
 * LocalStack SQS FIFO. Enabled with {@code -Dticketing.realInfra=true}.
 */
@EnabledIfSystemProperty(named = "ticketing.realInfra", matches = "true")
final class TwoReplicaInventoryIT {

  @Test
  void realInfraTwoReplicasFailoverS3SnapshotAndStaleOwnerFencing() {
    var clock = new RealInfraNodeStack.AdjustableClock(Instant.parse("2026-12-10T15:00:00Z"));
    String suffix = UUID.randomUUID().toString().substring(0, 8);
    try (RealInfraNodeStack nodeA = new RealInfraNodeStack("real-a#" + suffix, clock, 30);
        RealInfraNodeStack nodeB = new RealInfraNodeStack("real-b#" + suffix, clock, 30)) {
      UUID perfId = UUID.randomUUID();
      UUID catId = UUID.randomUUID();
      UUID campId = UUID.randomUUID();
      UUID offerId = UUID.randomUUID();
      Instant t0 = clock.instant();
      LaneKey lane0 = new LaneKey(perfId, 0);

      nodeA.init.execute(
          new InitializeInventoryCommand("real2-init", perfId, 1, Map.of(catId, 20)));
      nodeA.policy.execute(
          new ConfigurePolicyCommand(
              "real2-act",
              "ACTIVATE_POLICY",
              perfId,
              campId,
              RealInfraNodeStack.offer(
                  offerId, campId, perfId, catId, InventorySourceType.GENERAL, 20, 4, 4, true, t0),
              null,
              20));

      UUID customer = UUID.randomUUID();
      String permitKey = "real2-permit:" + suffix;
      nodeA.binding.execute(
          new ManageGrantBindingCommand(
              "real2-bind", perfId, 0, false, permitKey, customer, campId, t0.plusSeconds(300)));
      var res =
          nodeA.reserve.execute(
              new ReserveInventoryCommand(
                  customer,
                  campId,
                  perfId,
                  "real2-res-1",
                  List.of(new RequestedItem(offerId, 1L, 2)),
                  null,
                  permitKey,
                  null));
      assertEquals(ReserveOutcome.HELD, res.outcome());

      // Node B (non-owner) drains persistence into DynamoDB + S3 certified snapshot
      for (int i = 0; i < 32; i++) {
        var r = nodeB.worker.execute(new ProcessHandoffCommand(64));
        if (r.appliedBatches() + r.duplicateBatches() + r.sealsProcessed() == 0) {
          break;
        }
      }

      // Advance clock past Node A's lease + skew -> Node B recovers lane 0 into epoch 2
      clock.advanceSeconds(40);
      var rec =
          nodeB.recover.execute(
              new RecoverLaneCommand(perfId, 0, nodeB.ownership.ownerInstanceId(), 60));
      assertEquals(LaneLifecycleState.ACTIVE, rec.finalState());
      assertEquals(2L, rec.newEpoch());

      // Stale Node A is fenced on Redis & DynamoDB
      InventoryDomainException staleEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  nodeA.binding.execute(
                      new ManageGrantBindingCommand(
                          "real2-stale", perfId, 0, false, "real2-stale-permit")));
      assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, staleEx.code());

      var bucket = nodeB.engine.snapshotLane(lane0).orElseThrow().categoryBuckets().get(catId);
      assertEquals(20, bucket.effectiveCapacity());
      assertEquals(18, bucket.generalAvailable());
      assertEquals(2, bucket.held());
      assertTrue(nodeB.journal.findLatestCertifiedSnapshot(lane0).isPresent());
    }
  }
}
