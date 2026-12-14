package ticketing.projection.modules.readmodel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import ticketing.projection.configuration.ProjectionAuthAndSseFilter;
import ticketing.projection.configuration.RsaJwtVerifier;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applybookingevent.ApplyBookingEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycampaignevent.ApplyCampaignEventHandler;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventCommand;
import ticketing.projection.modules.readmodel.application.commands.applycatalogevent.ApplyCatalogEventHandler;
import ticketing.projection.modules.readmodel.application.ports.outbound.PublicSnapshotStorePort;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotHandler;
import ticketing.projection.modules.readmodel.infrastructure.metrics.MicrometerProjectionMetricsAdapter;
import ticketing.projection.modules.readmodel.infrastructure.realtime.InProcessRealtimeBroker;
import ticketing.projection.modules.readmodel.infrastructure.storage.S3AndRedisPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.GenerationFencedPublicSnapshotStore;
import ticketing.projection.modules.readmodel.infrastructure.store.InMemoryGenerationProjectionStore;

final class ProjectionPass3PrivacyAndSseTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

  @Test
  void aud25S3StoreFailsClosedOnTransientS3ErrorsAndCampaignPurgeFailureRecordsMetricAndOutbox() {
    S3Client brokenS3 = mock(S3Client.class);
    when(brokenS3.getObjectAsBytes(any(GetObjectRequest.class)))
        .thenThrow(SdkClientException.create("S3 503 Unavailable"));

    try (S3AndRedisPublicSnapshotStore store =
        new S3AndRedisPublicSnapshotStore(brokenS3, "bucket", "127.0.0.1", 1, "", "", MAPPER)) {
      assertThrows(
          SdkClientException.class,
          () -> store.publishWithGenerationFence("campaign:c1", 2L, "{}", NOW));
      assertThrows(
          SdkClientException.class, () -> store.purgeWithPrivacyTombstone("campaign:c1", 3L, NOW));
    }

    InMemoryGenerationProjectionStore memStore = new InMemoryGenerationProjectionStore();
    PublicSnapshotStorePort failingSnapshots = mock(PublicSnapshotStorePort.class);
    when(failingSnapshots.purgeWithPrivacyTombstone(any(), any(Long.class), any()))
        .thenThrow(SdkClientException.create("S3 purge error"));
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    MicrometerProjectionMetricsAdapter metrics = new MicrometerProjectionMetricsAdapter(meters);

    ApplyCampaignEventHandler handler =
        new ApplyCampaignEventHandler(memStore, failingSnapshots, metrics, FIXED_CLOCK);
    handler.handle(
        new ApplyCampaignEventCommand(
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            "VIP \"Presale\" \\ Line\nBreak",
            "RESTRICTED",
            "ACTIVE",
            2L));

    assertEquals(1.0, meters.get("ticketing_projection_privacy_purge_failures").counter().count());
    assertEquals(1, memStore.listPendingOutboxTasks().size());
  }

  @Test
  void aud25DualWriteShadowGenerationPreservesLiveEventsWithoutDoubleIncrementingBookingSequence() {
    InMemoryGenerationProjectionStore store = new InMemoryGenerationProjectionStore();
    GenerationFencedPublicSnapshotStore snapshots = new GenerationFencedPublicSnapshotStore();
    InProcessRealtimeBroker broker = new InProcessRealtimeBroker();

    ApplyCatalogEventHandler catalogHandler = new ApplyCatalogEventHandler(store, FIXED_CLOCK);
    ApplyBookingEventHandler bookingHandler =
        new ApplyBookingEventHandler(store, broker, FIXED_CLOCK);

    // Begin shadow generation rebuild (gen 2 active as shadow while gen 1 serves reads)
    long shadowGen = store.allocateShadowGeneration();
    assertEquals(2L, shadowGen);
    assertEquals(1L, store.activeGeneration());

    UUID eventId = UUID.randomUUID();
    catalogHandler.handle(
        new ApplyCatalogEventCommand(
            UUID.randomUUID(), eventId, "live-during-rebuild", "Live Event", "PUBLISHED", 1L));

    UUID bookingId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    var bkRes =
        bookingHandler.handle(
            new ApplyBookingEventCommand(
                UUID.randomUUID(),
                bookingId,
                customerId,
                "CONFIRMED",
                "COLLECTED",
                "AVAILABLE",
                2L,
                "BookingConfirmed",
                "{}"));
    assertEquals(1L, bkRes.streamSequence());

    // Cutover to shadowGen -> both live catalog event and live booking update are present!
    store.cutoverActiveGeneration(shadowGen);
    assertEquals(1, store.listPublicEvents(shadowGen).size());
    assertEquals(eventId, store.listPublicEvents(shadowGen).getFirst().eventId());
    assertTrue(store.findBookingProjection(shadowGen, bookingId).isPresent());
    assertEquals(1L, store.findBookingProjection(shadowGen, bookingId).get().latestSequence());
    assertEquals(1, store.listBookingEventsAfter(bookingId, 0L).size());

    // AUD-26: Special characters in PUBLIC campaign name produce valid RFC-8259 JSON
    ApplyCampaignEventHandler campHandler =
        new ApplyCampaignEventHandler(store, snapshots, FIXED_CLOCK);
    UUID campId = UUID.randomUUID();
    campHandler.handle(
        new ApplyCampaignEventCommand(
            UUID.randomUUID(),
            campId,
            eventId,
            "Rock \"Live\" \\ Stage\nOne\tVIP",
            "PUBLIC",
            "ACTIVE",
            1L));
    var snap = snapshots.findSnapshot("campaign:" + campId);
    assertTrue(snap.isPresent());
    JsonNode parsed;
    try {
      parsed = MAPPER.readTree(snap.get().payloadJson());
    } catch (Exception ex) {
      throw new AssertionError("Campaign snapshot payload must be valid RFC-8259 JSON", ex);
    }
    assertEquals("Rock \"Live\" \\ Stage\nOne\tVIP", parsed.get("name").asText());
  }

  @Test
  void
      aud26SseInitialConnectDoesNotReplayHistoricalEventsBackwardsWhileLastEventIdReplaysMonotonically()
          throws Exception {
    InMemoryGenerationProjectionStore store = new InMemoryGenerationProjectionStore();
    InProcessRealtimeBroker broker = new InProcessRealtimeBroker();
    ApplyBookingEventHandler bookingHandler =
        new ApplyBookingEventHandler(store, broker, FIXED_CLOCK);

    UUID bookingId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    for (int i = 1; i <= 3; i++) {
      bookingHandler.handle(
          new ApplyBookingEventCommand(
              UUID.randomUUID(),
              bookingId,
              customerId,
              "CONFIRMED",
              "COLLECTED",
              "AVAILABLE",
              i,
              "Event" + i,
              "{\"step\":" + i + "}"));
    }

    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    KeyPair kp = gen.generateKeyPair();
    String pubPem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(kp.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    RsaJwtVerifier verifier =
        new RsaJwtVerifier("ticketing-identity-service", "ticketing-api", pubPem, "", MAPPER);
    String token = sign(kp, customerId, NOW);

    ProjectionAuthAndSseFilter filter =
        new ProjectionAuthAndSseFilter(
            verifier,
            new GetBookingStreamSnapshotHandler(store),
            broker,
            MAPPER,
            FIXED_CLOCK,
            32,
            60_000L,
            60_000L,
            16);
    try {
      // Initial connect (NO Last-Event-ID): sends snapshot id: 3, MUST NOT replay id: 1, 2, 3!
      MockHttpServletRequest initReq =
          new MockHttpServletRequest("GET", "/api/v1/bookings/" + bookingId + "/stream");
      initReq.setAsyncSupported(true);
      initReq.addHeader("Authorization", "Bearer " + token);
      MockHttpServletResponse initResp = new MockHttpServletResponse();
      filter.doFilter(initReq, initResp, new MockFilterChain());
      String initBody = initResp.getContentAsString();
      assertTrue(initBody.contains("id: 3\nevent: snapshot"));
      assertFalse(initBody.contains("event: Event1"), "Initial connect must not replay Event1");
      assertFalse(initBody.contains("event: Event2"), "Initial connect must not replay Event2");
      assertFalse(initBody.contains("event: Event3"), "Initial connect must not replay Event3");

      // Reconnect with Last-Event-ID: 1 -> replays strictly > 1 (Event2 and Event3)
      MockHttpServletRequest reconReq =
          new MockHttpServletRequest("GET", "/api/v1/bookings/" + bookingId + "/stream");
      reconReq.setAsyncSupported(true);
      reconReq.addHeader("Authorization", "Bearer " + token);
      reconReq.addHeader("Last-Event-ID", "1");
      MockHttpServletResponse reconResp = new MockHttpServletResponse();
      filter.doFilter(reconReq, reconResp, new MockFilterChain());
      String reconBody = reconResp.getContentAsString();
      assertFalse(reconBody.contains("event: Event1"));
      assertTrue(reconBody.contains("id: 2\nevent: Event2"));
      assertTrue(reconBody.contains("id: 3\nevent: Event3"));
    } finally {
      filter.shutdown();
    }
  }

  private static String sign(KeyPair kp, UUID sub, Instant now) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString(
            "{\"alg\":\"RS256\",\"typ\":\"JWT\",\"kid\":\"p-k1\"}"
                .getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", sub.toString());
    claims.put("roles", List.of("CUSTOMER"));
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
}
