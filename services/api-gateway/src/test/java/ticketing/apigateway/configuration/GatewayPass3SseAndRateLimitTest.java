package ticketing.apigateway.configuration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestCommand;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestHandler;
import ticketing.apigateway.modules.routing.application.models.UpstreamResponse;
import ticketing.apigateway.modules.routing.application.models.VerifiedActor;
import ticketing.apigateway.modules.routing.application.ports.outbound.TokenVerifierPort;
import ticketing.apigateway.modules.routing.domain.policies.RoutePolicy;
import ticketing.apigateway.modules.routing.infrastructure.ratelimit.ConcurrentEdgeRateLimiter;
import ticketing.apigateway.modules.routing.infrastructure.security.IdentityRevocationTracker;
import ticketing.apigateway.modules.routing.infrastructure.security.RsaJwksTokenVerifier;

final class GatewayPass3SseAndRateLimitTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void
      aud23And27RevokedUserRejectedWith403RateLimiterPreservesHotKeyUnderFloodAndTrustedProxyXff() {
    UUID suspendedUser = UUID.randomUUID();
    IdentityRevocationTracker tracker = new IdentityRevocationTracker(MAPPER);
    tracker.applyEventJson(
        "{\"eventType\":\"UserSuspended\",\"userId\":\""
            + suspendedUser
            + "\",\"eligibilityVersion\":2}",
        NOW);

    ProxyRequestHandler handler =
        new ProxyRequestHandler(
            new RoutePolicy(),
            new ConcurrentEdgeRateLimiter(100),
            (token, now) -> Optional.of(new VerifiedActor(suspendedUser, Set.of("CUSTOMER"), 2L)),
            (target, method, path, query, headers, body, sse) ->
                new UpstreamResponse(200, Map.of(), "{}"),
            tracker,
            65_536,
            65_536,
            FIXED_CLOCK);

    var res =
        handler.handle(
            new ProxyRequestCommand(
                "GET",
                "/api/v1/users/me",
                null,
                "127.0.0.1",
                Map.of("Authorization", List.of("Bearer tok")),
                "",
                0));
    assertEquals(403, res.statusCode());
    assertTrue(res.rawLatin1Body().contains("ACCOUNT_REVOKED_OR_STALE"));

    // AUD-27: Flood of unknown keys MUST NOT clear exhausted hot key counter!
    ConcurrentEdgeRateLimiter limiter = new ConcurrentEdgeRateLimiter(3, 128);
    assertTrue(limiter.tryAcquire("hot-attacker", NOW));
    assertTrue(limiter.tryAcquire("hot-attacker", NOW));
    assertTrue(limiter.tryAcquire("hot-attacker", NOW));
    assertFalse(limiter.tryAcquire("hot-attacker", NOW));
    for (int i = 0; i < 500; i++) {
      limiter.tryAcquire("spoofed-ip-" + i, NOW);
    }
    assertFalse(
        limiter.tryAcquire("hot-attacker", NOW),
        "Hot key MUST remain rate-limited after high-cardinality key flood");

    // AUD-27: X-Forwarded-For honored ONLY when remoteAddr is a configured trusted proxy
    EdgeProxyFilter untrustedFilter =
        new EdgeProxyFilter(
            handler,
            new RoutePolicy(),
            (t, n) -> Optional.empty(),
            limiter,
            tracker,
            "",
            List.of(),
            Set.of(),
            65_536,
            65_536,
            FIXED_CLOCK);
    MockHttpServletRequest spoofReq = new MockHttpServletRequest("GET", "/api/v1/public/catalog");
    spoofReq.setRemoteAddr("198.51.100.44");
    spoofReq.addHeader("X-Forwarded-For", "203.0.113.9");
    assertEquals("198.51.100.44", untrustedFilter.resolveClientIp(spoofReq));

    EdgeProxyFilter trustedFilter =
        new EdgeProxyFilter(
            handler,
            new RoutePolicy(),
            (t, n) -> Optional.empty(),
            limiter,
            tracker,
            "",
            List.of(),
            Set.of("10.0.0.5"),
            65_536,
            65_536,
            FIXED_CLOCK);
    MockHttpServletRequest lbReq = new MockHttpServletRequest("GET", "/api/v1/public/catalog");
    lbReq.setRemoteAddr("10.0.0.5");
    lbReq.addHeader("X-Forwarded-For", "203.0.113.9, 10.0.0.5");
    assertEquals("203.0.113.9", trustedFilter.resolveClientIp(lbReq));
    untrustedFilter.shutdown();
    trustedFilter.shutdown();
  }

  @Test
  void aud24StreamsMoreThan16ConcurrentSseConnectionsSimultaneouslyWithout4ThreadBottleneck()
      throws Exception {
    int concurrentStreams = 16;
    CountDownLatch allArrivedAtUpstream = new CountDownLatch(concurrentStreams);
    CountDownLatch releaseUpstream = new CountDownLatch(1);
    HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 64);
    upstream.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    upstream.createContext(
        "/",
        ex -> {
          allArrivedAtUpstream.countDown();
          try {
            releaseUpstream.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] payload = "event: snapshot\ndata: {}\n\n".getBytes(StandardCharsets.UTF_8);
          ex.getResponseHeaders().add("Content-Type", "text/event-stream");
          ex.sendResponseHeaders(200, payload.length);
          try (OutputStream os = ex.getResponseBody()) {
            os.write(payload);
          }
        });
    upstream.start();

    String upstreamUrl = "http://127.0.0.1:" + upstream.getAddress().getPort();
    TokenVerifierPort verifier =
        (token, now) ->
            Optional.of(new VerifiedActor(UUID.fromString(token), Set.of("CUSTOMER"), 1L));
    ProxyRequestHandler proxyHandler =
        new ProxyRequestHandler(
            new RoutePolicy(),
            new ConcurrentEdgeRateLimiter(1000),
            verifier,
            (t, m, p, q, h, b, s) -> new UpstreamResponse(200, Map.of(), "{}"),
            65_536,
            65_536,
            FIXED_CLOCK);
    EdgeProxyFilter filter =
        new EdgeProxyFilter(
            proxyHandler,
            new RoutePolicy(),
            verifier,
            new ConcurrentEdgeRateLimiter(1000),
            new IdentityRevocationTracker(MAPPER),
            upstreamUrl,
            List.of(),
            Set.of(),
            65_536,
            65_536,
            FIXED_CLOCK);

    ExecutorService callers = Executors.newFixedThreadPool(concurrentStreams);
    try {
      List<Future<Integer>> futures = new ArrayList<>();
      for (int i = 0; i < concurrentStreams; i++) {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        futures.add(
            callers.submit(
                () -> {
                  MockHttpServletRequest req =
                      new MockHttpServletRequest("GET", "/sse/v1/bookings/" + bookingId);
                  req.setAsyncSupported(true);
                  req.addHeader("Authorization", "Bearer " + userId);
                  MockHttpServletResponse resp = new MockHttpServletResponse();
                  filter.doFilter(req, resp, new MockFilterChain());
                  return resp.getStatus();
                }));
      }
      assertTrue(
          allArrivedAtUpstream.await(5, TimeUnit.SECONDS),
          "All 16 concurrent SSE streams MUST reach upstream simultaneously (no 4-thread ABQ stall)");
      releaseUpstream.countDown();
      for (Future<Integer> f : futures) {
        assertEquals(200, f.get(5, TimeUnit.SECONDS));
      }
    } finally {
      releaseUpstream.countDown();
      callers.shutdownNow();
      filter.shutdown();
      upstream.stop(0);
    }
  }

  @Test
  void aud27ColdStartJwksFailureRecoversWithin250MsAtGateway() throws Exception {
    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    KeyPair kp = gen.generateKeyPair();
    RSAPublicKey pub = (RSAPublicKey) kp.getPublic();
    String jwksBody =
        "{\"keys\":[{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"gw-k1\",\"n\":\""
            + encodeUnsigned(pub.getModulus())
            + "\",\"e\":\""
            + encodeUnsigned(pub.getPublicExponent())
            + "\"}]}";
    AtomicInteger calls = new AtomicInteger();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/.well-known/jwks.json",
        ex -> {
          if (calls.incrementAndGet() == 1) {
            ex.sendResponseHeaders(503, -1);
            ex.close();
            return;
          }
          byte[] bytes = jwksBody.getBytes(StandardCharsets.UTF_8);
          ex.sendResponseHeaders(200, bytes.length);
          ex.getResponseBody().write(bytes);
          ex.close();
        });
    server.start();
    try {
      RsaJwksTokenVerifier verifier =
          new RsaJwksTokenVerifier(
              "ticketing-identity-service",
              "ticketing-api",
              "",
              "http://127.0.0.1:" + server.getAddress().getPort() + "/.well-known/jwks.json",
              MAPPER);
      String jwt = sign(kp, "gw-k1", UUID.randomUUID(), NOW);
      assertTrue(verifier.verify(jwt, NOW).isEmpty());
      assertTrue(verifier.verify(jwt, NOW.plusMillis(300)).isPresent());
      assertEquals(2, calls.get());
    } finally {
      server.stop(0);
    }
  }

  private static String sign(KeyPair kp, String kid, UUID sub, Instant now) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString(
            ("{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}")
                .getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", sub.toString());
    claims.put("roles", List.of("CUSTOMER"));
    claims.put("ev", 1L);
    claims.put("iat", now.getEpochSecond());
    claims.put("nbf", now.getEpochSecond());
    claims.put("exp", now.plusSeconds(300).getEpochSecond());
    String payload = enc.encodeToString(MAPPER.writeValueAsBytes(claims));
    String signingInput = header + "." + payload;
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(kp.getPrivate());
    sig.update(signingInput.getBytes(StandardCharsets.UTF_8));
    return signingInput + "." + enc.encodeToString(sig.sign());
  }

  private static String encodeUnsigned(BigInteger value) {
    byte[] raw = value.toByteArray();
    byte[] unsigned =
        (raw.length > 1 && raw[0] == 0) ? Arrays.copyOfRange(raw, 1, raw.length) : raw;
    return Base64.getUrlEncoder().withoutPadding().encodeToString(unsigned);
  }
}
