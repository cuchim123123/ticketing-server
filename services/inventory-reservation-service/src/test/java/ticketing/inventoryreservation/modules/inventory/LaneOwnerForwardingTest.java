package ticketing.inventoryreservation.modules.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import ticketing.inventoryreservation.configuration.LaneOwnerForwardingFilter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.infrastructure.crypto.Sha256HashAdapter;
import ticketing.inventoryreservation.modules.inventory.infrastructure.dynamodb.InMemoryInventoryJournalStore;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;
import ticketing.inventoryreservation.modules.inventory.infrastructure.redis.InMemoryLuaLaneEngine;

final class LaneOwnerForwardingTest {

  @Test
  void forwardsNonOwnerReservationToActivePeerEndpointAndPreventsLoops() throws Exception {
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryInventoryJournalStore journal = new InMemoryInventoryJournalStore(hash, mapper);
    Instant now = Instant.parse("2026-12-06T03:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    AtomicReference<String> observedHop = new AtomicReference<>();
    AtomicReference<String> observedBody = new AtomicReference<>();
    HttpServer peerServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    peerServer.createContext(
        "/api/v1/reservations",
        exchange -> {
          observedHop.set(exchange.getRequestHeaders().getFirst("X-Inventory-Forward-Hop"));
          observedBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          byte[] resp =
              "{\"outcome\":\"HELD\",\"forwarded\":true}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(201, resp.length);
          exchange.getResponseBody().write(resp);
          exchange.close();
        });
    peerServer.start();
    try {
      String peerUrl = "http://127.0.0.1:" + peerServer.getAddress().getPort();
      var peerLease = journal.acquireInitialLease(lane0, "node-alpha", peerUrl, now, 60);
      engine.initializeCapacity(
          lane0, peerLease.epoch(), peerLease.ownerInstanceId(), "op-init", Map.of(catId, 10), now);

      LeaseOwnershipCoordinator nodeBetaOwnership =
          new LeaseOwnershipCoordinator(
              journal, "node-beta", "http://127.0.0.1:19999", Duration.ofSeconds(3), 0L);
      LaneOwnerForwardingFilter filter =
          new LaneOwnerForwardingFilter(engine, journal, nodeBetaOwnership, mapper, clock);

      String payload =
          "{\"campaignId\":\""
              + UUID.randomUUID()
              + "\",\"performanceId\":\""
              + perfId
              + "\",\"items\":[]}";
      MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/reservations");
      req.setUserPrincipal(() -> customerId.toString());
      req.addHeader("Authorization", "Bearer test-token");
      req.addHeader("Idempotency-Key", "fwd-idem-1");
      req.setContentType("application/json");
      req.setContent(payload.getBytes(StandardCharsets.UTF_8));

      MockHttpServletResponse resp = new MockHttpServletResponse();
      AtomicBoolean localChainInvoked = new AtomicBoolean(false);
      filter.doFilter(
          req,
          resp,
          new MockFilterChain() {
            @Override
            public void doFilter(
                jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
              localChainInvoked.set(true);
            }
          });

      assertEquals(201, resp.getStatus());
      assertEquals("1", observedHop.get());
      assertEquals(payload, observedBody.get());
      assertTrue(resp.getContentAsString().contains("\"forwarded\":true"));
      assertEquals(
          false, localChainInvoked.get(), "Peer-forwarded request must not invoke local chain");

      // Second hop with X-Inventory-Forward-Hop: 1 must NOT loop back to peer!
      MockHttpServletRequest loopReq = new MockHttpServletRequest("POST", "/api/v1/reservations");
      loopReq.setUserPrincipal(() -> customerId.toString());
      loopReq.addHeader("X-Inventory-Forward-Hop", "1");
      loopReq.setContent(payload.getBytes(StandardCharsets.UTF_8));
      MockHttpServletResponse loopResp = new MockHttpServletResponse();
      AtomicBoolean loopChainInvoked = new AtomicBoolean(false);
      filter.doFilter(
          loopReq,
          loopResp,
          new MockFilterChain() {
            @Override
            public void doFilter(
                jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
              loopChainInvoked.set(true);
            }
          });
      assertTrue(
          loopChainInvoked.get(), "Forwarded hop must pass to local handler (no infinite loop)");
    } finally {
      peerServer.stop(0);
    }
  }

  @Test
  void skipsDynamoDbLookupWhenReplicaHoldsFreshLocalLease() throws Exception {
    ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    Sha256HashAdapter hash = new Sha256HashAdapter();
    InMemoryLuaLaneEngine engine = new InMemoryLuaLaneEngine(hash, mapper);
    InMemoryInventoryJournalStore delegate = new InMemoryInventoryJournalStore(hash, mapper);
    Instant now = Instant.parse("2026-12-06T03:00:00Z");
    Clock clock = Clock.fixed(now, ZoneOffset.UTC);

    UUID perfId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    LaneKey lane0 = new LaneKey(perfId, 0);

    var ownership =
        new LeaseOwnershipCoordinator(
            delegate, "node-local", "http://127.0.0.1:18081", Duration.ofSeconds(2), 500_000_000L);

    // Fail loudly if filter invokes findLeaseFresh despite fresh local ownership!
    var failingStore =
        (ticketing.inventoryreservation.modules.inventory.application.ports.outbound
                .InventoryJournalStorePort)
            java.lang.reflect.Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {
                  ticketing.inventoryreservation.modules.inventory.application.ports.outbound
                      .InventoryJournalStorePort.class
                },
                (proxy, method, args) -> {
                  if ("findLeaseFresh".equals(method.getName())) {
                    throw new AssertionError(
                        "LaneOwnerForwardingFilter must not call findLeaseFresh when locally owned");
                  }
                  return method.invoke(delegate, args);
                });

    LaneOwnerForwardingFilter filter =
        new LaneOwnerForwardingFilter(engine, failingStore, ownership, mapper, clock);
    var lease = ownership.acquireInitialLease(lane0, now, 60);
    engine.initializeCapacity(
        lane0, lease.epoch(), lease.ownerInstanceId(), "op-init-local", Map.of(catId, 10), now);
    String payload =
        "{\"campaignId\":\""
            + UUID.randomUUID()
            + "\",\"performanceId\":\""
            + perfId
            + "\",\"items\":[]}";
    MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/reservations");
    req.setUserPrincipal(() -> customerId.toString());
    req.setContentType("application/json");
    req.setContent(payload.getBytes(StandardCharsets.UTF_8));
    MockHttpServletResponse resp = new MockHttpServletResponse();
    AtomicBoolean localChainInvoked = new AtomicBoolean(false);
    filter.doFilter(
        req,
        resp,
        new MockFilterChain() {
          @Override
          public void doFilter(
              jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
            localChainInvoked.set(true);
          }
        });
    assertTrue(
        localChainInvoked.get(),
        "Locally owned lane request must dispatch locally with zero DynamoDB reads");
  }
}
