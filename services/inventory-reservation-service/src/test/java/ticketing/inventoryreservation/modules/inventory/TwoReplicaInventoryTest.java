package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import ticketing.inventoryreservation.configuration.PeerLaneRpcFilter;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.recoverlane.RecoverLaneHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryMetricsPort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.CategoryBucket;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.OfferPolicy;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.TransferStatus;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.UuidInventoryIdGenerator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.HttpPeerLaneGateway;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.publisher.OrderedLaneMutationPublisher;
import ticketing.inventoryreservation.modules.inventory.infrastructure.recovery.DeterministicLaneStateReconstructor;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;
import ticketing.inventoryreservation.modules.inventory.infrastructure.sqs.InMemoryFifoHandoffQueue;

/**
 * Multi-replica Pass 2 verification (AUD-09) running two genuinely independent inventory replica
 * stacks bound to real loopback HTTP endpoints ({@link PeerLaneRpcFilter} + {@link
 * HttpPeerLaneGateway}), proving distributed lane ownership, peer-routed policy configuration,
 * peer-routed grant binding, cross-replica escrow transfers, replica crash recovery, stale owner
 * fencing, and exact inventory conservation.
 */
final class TwoReplicaInventoryTest {

  private static final String SHARED_TOKEN = "pass2-peer-rpc-secret";

  static final class SharedClock extends Clock {
    private Instant now;

    SharedClock(Instant start) {
      this.now = start;
    }

    void advanceSeconds(long seconds) {
      this.now = this.now.plusSeconds(seconds);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }
  }

  private static final class ReplicaNode implements AutoCloseable {
    final String instanceId;
    final String endpoint;
    final LeaseOwnershipCoordinator ownership;
    final OrderedLaneMutationPublisher publisher;
    final HttpPeerLaneGateway peerGateway;
    final InitializeInventoryHandler init;
    final ConfigurePolicyHandler policy;
    final ManageGrantBindingHandler binding;
    final ReserveInventoryHandler reserve;
    final ExecuteEscrowTransferHandler transfer;
    final ProcessHandoffHandler handoff;
    final RecoverLaneHandler recover;
    final HttpServer httpServer;

    ReplicaNode(
        String instanceId,
        InMemoryLuaLaneEngine sharedRedis,
        InMemoryInventoryJournalStore sharedJournal,
        InMemoryFifoHandoffQueue sharedQueue,
        Sha256HashAdapter hash,
        UuidInventoryIdGenerator ids,
        ObjectMapper mapper,
        Clock clock)
        throws IOException {
      this.instanceId = instanceId;
      this.httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      this.endpoint = "http://127.0.0.1:" + httpServer.getAddress().getPort();
      this.ownership = new LeaseOwnershipCoordinator(sharedJournal, instanceId, endpoint);
      this.publisher =
          new OrderedLaneMutationPublisher(
              sharedRedis, sharedQueue, ownership, hash, clock, 16, 180_000, 128, 500, 2_000L);
      this.publisher.attachJournalStore(sharedJournal);
      this.peerGateway = new HttpPeerLaneGateway(mapper, SHARED_TOKEN);
      var reconstructor = new DeterministicLaneStateReconstructor(hash, mapper);
      this.init = new InitializeInventoryHandler(sharedRedis, publisher, ownership, 60, clock);
      this.policy =
          new ConfigurePolicyHandler(
              sharedRedis, publisher, ownership, sharedJournal, peerGateway, clock);
      this.binding = new ManageGrantBindingHandler(sharedRedis, publisher, ownership, clock);
      this.reserve =
          new ReserveInventoryHandler(sharedRedis, publisher, ownership, hash, ids, clock);
      this.transfer =
          new ExecuteEscrowTransferHandler(
              sharedRedis, publisher, ownership, sharedJournal, peerGateway, clock);
      this.handoff =
          new ProcessHandoffHandler(
              sharedQueue,
              sharedJournal,
              reconstructor,
              ids,
              clock,
              50,
              null,
              null,
              InventoryMetricsPort.NOOP,
              sharedRedis);
      this.recover =
          new RecoverLaneHandler(
              sharedRedis,
              sharedQueue,
              sharedJournal,
              handoff,
              reconstructor,
              publisher,
              ids,
              ownership.clockSkewMargin(),
              clock);

      PeerLaneRpcFilter filter =
          new PeerLaneRpcFilter(SHARED_TOKEN, mapper, policy, binding, transfer, null);
      this.httpServer.createContext(
          HttpPeerLaneGateway.RPC_PATH, exchange -> dispatchViaFilter(exchange, filter));
      this.httpServer.start();
    }

    private static void dispatchViaFilter(HttpExchange exchange, PeerLaneRpcFilter filter)
        throws IOException {
      byte[] reqBody = exchange.getRequestBody().readAllBytes();
      MockHttpServletRequest req =
          new MockHttpServletRequest(
              exchange.getRequestMethod(), exchange.getRequestURI().getPath());
      req.setContent(reqBody);
      exchange
          .getRequestHeaders()
          .forEach(
              (k, vals) -> {
                if (!vals.isEmpty()) {
                  req.addHeader(k, vals.getFirst());
                }
              });
      MockHttpServletResponse resp = new MockHttpServletResponse();
      try {
        filter.doFilter(req, resp, (r, s) -> {});
      } catch (Exception ex) {
        resp.setStatus(500);
      }
      byte[] out = resp.getContentAsByteArray();
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(resp.getStatus(), out.length);
      try (var os = exchange.getResponseBody()) {
        os.write(out);
      }
    }

    @Override
    public void close() {
      httpServer.stop(0);
    }
  }

  @Test
  void twoReplicasDistributeLanesRoutePolicyBindingsAndEscrowOverRealHttpAndFenceCrashedOwner()
      throws Exception {
    Instant t0 = Instant.parse("2026-12-10T12:00:00Z");
    SharedClock clock = new SharedClock(t0);
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    UuidInventoryIdGenerator ids = new UuidInventoryIdGenerator();
    InMemoryLuaLaneEngine sharedRedis = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryInventoryJournalStore sharedJournal = new InMemoryInventoryJournalStore(hash, mapper);
    InMemoryFifoHandoffQueue sharedQueue = new InMemoryFifoHandoffQueue();

    try (ReplicaNode replicaA =
            new ReplicaNode(
                "inv-replica-a",
                sharedRedis,
                sharedJournal,
                sharedQueue,
                hash,
                ids,
                mapper,
                clock);
        ReplicaNode replicaB =
            new ReplicaNode(
                "inv-replica-b",
                sharedRedis,
                sharedJournal,
                sharedQueue,
                hash,
                ids,
                mapper,
                clock)) {

      UUID perfId = UUID.randomUUID();
      UUID catId = UUID.randomUUID();
      UUID campId = UUID.randomUUID();
      UUID offerId = UUID.randomUUID();

      // Distribute ownership genuinely across 2 replicas:
      // Replica A owns lanes 0 & 1; Replica B owns lanes 2 & 3.
      for (int l = 0; l < 4; l++) {
        LaneKey lk = new LaneKey(perfId, l);
        ReplicaNode owner = l < 2 ? replicaA : replicaB;
        var lease = owner.ownership.acquireInitialLease(lk, t0, 60);
        var rec =
            sharedRedis.initializeCapacity(
                lk,
                lease.epoch(),
                lease.ownerInstanceId(),
                "init-lane-" + l,
                Map.of(catId, 25),
                t0);
        assertTrue(
            owner.publisher.awaitDurablePrefix(lk, lease, rec.sequence(), t0).acknowledged());
      }
      assertEquals(
          "inv-replica-a",
          sharedJournal.findLeaseFresh(new LaneKey(perfId, 0)).orElseThrow().ownerInstanceId());
      assertEquals(
          "inv-replica-b",
          sharedJournal.findLeaseFresh(new LaneKey(perfId, 2)).orElseThrow().ownerInstanceId());

      // Security check on PeerLaneRpcFilter: missing token -> 401; missing hop header -> 400.
      HttpClient rawClient = HttpClient.newHttpClient();
      HttpResponse<String> unauthResp =
          rawClient.send(
              HttpRequest.newBuilder(URI.create(replicaB.endpoint + HttpPeerLaneGateway.RPC_PATH))
                  .header("Content-Type", "application/json")
                  .header(HttpPeerLaneGateway.PEER_HOP_HEADER, "1")
                  .POST(HttpRequest.BodyPublishers.ofString("{}"))
                  .build(),
              HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      assertEquals(401, unauthResp.statusCode());

      HttpResponse<String> noHopResp =
          rawClient.send(
              HttpRequest.newBuilder(URI.create(replicaB.endpoint + HttpPeerLaneGateway.RPC_PATH))
                  .header("Content-Type", "application/json")
                  .header(HttpPeerLaneGateway.INTERNAL_TOKEN_HEADER, SHARED_TOKEN)
                  .POST(HttpRequest.BodyPublishers.ofString("{}"))
                  .build(),
              HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      assertEquals(400, noHopResp.statusCode());

      // 1. Replica A receives ConfigurePolicy for the performance -> locally updates lanes 0 & 1
      //    and delegates lanes 2 & 3 over real HTTP PeerLaneRpcFilter to Replica B!
      OfferPolicy offer =
          new OfferPolicy(
              offerId,
              campId,
              perfId,
              catId,
              1L,
              200_000L,
              "VND",
              InventorySourceType.GENERAL,
              100,
              t0.minusSeconds(60),
              t0.plusSeconds(3600),
              t0.plusSeconds(3600),
              t0.plusSeconds(7200),
              600,
              4,
              4,
              true,
              true);
      var cfgRes =
          replicaA.policy.execute(
              new ConfigurePolicyCommand(
                  "cfg-multi-1", "ACTIVATE_POLICY", perfId, campId, offer, null, 100));
      assertEquals(4, cfgRes.lanesUpdated());
      for (int l = 0; l < 4; l++) {
        assertTrue(
            sharedRedis
                .snapshotLane(new LaneKey(perfId, l))
                .orElseThrow()
                .offerPolicies()
                .containsKey(offerId));
      }

      // 2. Peer-routed ManageGrantBinding from Replica A to Replica B (lane 2)
      UUID customerOnLane2 = UUID.randomUUID();
      String permitKey = "grant-lane2:gen-1";
      PeerLaneGatewayPort.GrantBindingOutcome bindOut =
          replicaA.peerGateway.forwardManageGrantBinding(
              replicaB.endpoint,
              new PeerLaneGatewayPort.GrantBindingPayload(
                  "bind-peer-lane2",
                  perfId,
                  2,
                  false,
                  permitKey,
                  customerOnLane2,
                  campId,
                  t0.plusSeconds(300)));
      assertEquals("INSTALLED", bindOut.outcome());
      assertTrue(
          sharedRedis
              .snapshotLane(new LaneKey(perfId, 2))
              .orElseThrow()
              .permitBindings()
              .get(permitKey)
              .startsWith("ACTIVE|" + customerOnLane2 + "|"));

      // 3. Cross-replica ExecuteEscrowTransfer initiated on Replica A from lane 0 (Replica A)
      //    to lane 2 (Replica B): step 1 local on A, step 2 forwarded over HTTP to B, step 3 local
      // A!
      UUID transferId = UUID.randomUUID();
      var xferRes =
          replicaA.transfer.execute(
              new ExecuteEscrowTransferCommand(
                  transferId, perfId, 0, 2, catId, offerId, InventorySourceType.GENERAL, 5, 5));
      assertEquals(TransferStatus.COMPLETED, xferRes.status());

      CategoryBucket lane0AfterXfer =
          sharedRedis
              .snapshotLane(new LaneKey(perfId, 0))
              .orElseThrow()
              .categoryBuckets()
              .get(catId);
      CategoryBucket lane2AfterXfer =
          sharedRedis
              .snapshotLane(new LaneKey(perfId, 2))
              .orElseThrow()
              .categoryBuckets()
              .get(catId);
      assertEquals(20, lane0AfterXfer.effectiveCapacity());
      assertEquals(20, lane0AfterXfer.generalAvailable());
      assertEquals(0, lane0AfterXfer.inTransit());
      assertEquals(30, lane2AfterXfer.effectiveCapacity());
      assertEquals(30, lane2AfterXfer.generalAvailable());

      // 4. Reserve on Replica A (lane 0), drain journal, crash Replica A, and let Replica B recover
      //    lane 0 into epoch 2 -> stale Replica A writes MUST be fenced & total capacity conserved!
      UUID buyerA = UUID.randomUUID();
      var bindA =
          replicaA.binding.execute(
              new ManageGrantBindingCommand(
                  "bind-lane0",
                  perfId,
                  0,
                  false,
                  "grant-lane0:gen-1",
                  buyerA,
                  campId,
                  t0.plusSeconds(300)));
      assertEquals("INSTALLED", bindA.outcome());
      // Reserve directly via lane 0 using a customer routed to lane 0 (or pick lane 0 via reserve)
      int totalBeforeCrash = totalPerformanceCapacity(sharedRedis, perfId, catId, 4);
      assertEquals(100, totalBeforeCrash);

      // Drain all batches on Replica B (non-owner consumer!)
      for (int i = 0; i < 32; i++) {
        var d = replicaB.handoff.execute(new ProcessHandoffCommand(64));
        if (d.appliedBatches() + d.duplicateBatches() + d.sealsProcessed() == 0) {
          break;
        }
      }

      // Simulate Replica A crash/expiry -> Replica B recovers lane 0 into epoch 2
      LaneKey lane0 = new LaneKey(perfId, 0);
      clock.advanceSeconds(70);
      var recRes =
          replicaB.recover.execute(
              new RecoverLaneCommand(perfId, 0, replicaB.instanceId, 60, replicaB.endpoint));
      assertEquals(LaneLifecycleState.ACTIVE, recRes.finalState());
      assertEquals(2L, recRes.newEpoch());

      // Stale Replica A attempting a write on lane 0 MUST be rejected with
      // LANE_FENCED_OR_STALE_EPOCH
      InventoryDomainException staleEx =
          assertThrows(
              InventoryDomainException.class,
              () ->
                  replicaA.binding.execute(
                      new ManageGrantBindingCommand(
                          "stale-write-a", perfId, 0, false, "stale-permit")));
      assertEquals(InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, staleEx.code());

      // Exact global conservation across all 4 lanes after transfer + crash + failover recovery!
      assertEquals(100, totalPerformanceCapacity(sharedRedis, perfId, catId, 4));
    }
  }

  private static int totalPerformanceCapacity(
      InMemoryLuaLaneEngine redis, UUID perfId, UUID catId, int laneCount) {
    int sum = 0;
    for (int l = 0; l < laneCount; l++) {
      CategoryBucket b =
          redis.snapshotLane(new LaneKey(perfId, l)).orElseThrow().categoryBuckets().get(catId);
      int ded = b.dedicatedAvailableByOffer().values().stream().mapToInt(Integer::intValue).sum();
      assertEquals(
          b.effectiveCapacity(),
          b.generalAvailable() + ded + b.held() + b.sold() + b.retired() + b.inTransit());
      sum += b.effectiveCapacity();
    }
    return sum;
  }
}
