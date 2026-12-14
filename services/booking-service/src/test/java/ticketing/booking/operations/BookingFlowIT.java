package ticketing.booking.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;
import ticketing.booking.bootstrap.BookingApplication;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeCommand;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeHandler;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultCommand;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultHandler;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationCommand;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingCommand;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsCommand;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsHandler;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsCommand;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsHandler;
import ticketing.booking.modules.booking.application.models.BookingOutboxSummary;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.infrastructure.messaging.BookingMessagingRuntimeWorker;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxDeadLetterRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxGroupBarrierRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRetryStateRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxGroupCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

@Testcontainers
@ActiveProfiles("test")
@SpringBootTest(
    classes = BookingApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "server.address=127.0.0.1",
      "management.server.address=127.0.0.1",
      "management.server.port=0",
      "spring.flyway.enabled=true",
      "spring.jpa.hibernate.ddl-auto=validate",
      "ticketing.security.issuer=ticketing-identity-service",
      "ticketing.security.audience=ticketing-api"
    })
@AutoConfigureObservability
final class BookingFlowIT {
  @Container
  private static final PostgreSQLContainer<?> POSTGRES =
      new PostgreSQLContainer<>("postgres:17.2-alpine");

  private static final KeyPair TEST_KEY_PAIR = generateRsaKeyPair();

  @DynamicPropertySource
  static void registerPublicKey(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
    String pem =
        "-----BEGIN PUBLIC KEY-----\n"
            + Base64.getEncoder().encodeToString(TEST_KEY_PAIR.getPublic().getEncoded())
            + "\n-----END PUBLIC KEY-----";
    registry.add("ticketing.security.public-key-pem", () -> pem);
  }

  @Autowired private TestRestTemplate restTemplate;
  @Autowired private ObjectMapper objectMapper;
  @Autowired private BookingMessagingPort messagingPort;
  @Autowired private SpringDataBookingOutboxRepository outboxRepository;
  @Autowired private SpringDataBookingOutboxGroupCursorRepository sqsCursorRepository;
  @Autowired private SpringDataBookingKafkaOutboxRepository kafkaOutboxRepository;
  @Autowired private SpringDataBookingKafkaOutboxCursorRepository kafkaCursorRepository;
  @Autowired private SpringDataBookingInboxGroupBarrierRepository groupBarrierRepository;
  @Autowired private SpringDataBookingInboxRetryStateRepository retryStateRepository;
  @Autowired private SpringDataBookingInboxDeadLetterRepository deadLetterRepository;
  @Autowired private SpringDataBookingSchedulerLeaseRepository leaseRepository;
  @Autowired private TransactionRunner transactionRunner;
  @Autowired private Clock clock;
  @Autowired private MaterializeBookingHandler materializeBookingHandler;
  @Autowired private ApplyPaymentOutcomeHandler applyPaymentOutcomeHandler;
  @Autowired private HandleEntitlementResultHandler entitlementResultHandler;
  @Autowired private HandleOrganizerCancellationHandler organizerCancellationHandler;
  @Autowired private HandleRefundSettledHandler refundSettledHandler;
  @Autowired private SweepExpiredCheckoutsHandler sweepExpiredCheckoutsHandler;
  @Autowired private SweepCheckInCloseExceptionsHandler sweepCheckInCloseExceptionsHandler;

  @Test
  void enforcesBookingSagaSafeReleaseLateCollectionWithdrawalCv25AndNoShowPolicyCv21Cv22()
      throws Exception {
    UUID customerId = UUID.randomUUID();
    UUID otherCustomer = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    String customerToken = signToken(customerId, List.of("CUSTOMER"));
    String otherToken = signToken(otherCustomer, List.of("CUSTOMER"));
    String serviceToken = signToken(UUID.randomUUID(), List.of("INTERNAL_SERVICE"));

    // 1. Happy Path + CV-22 No-Show Non-Refundable!
    UUID b1 = materializeBooking(customerId, perfId, serviceToken);
    ResponseEntity<JsonNode> checkout =
        restTemplate.exchange(
            "/api/v1/bookings/" + b1 + "/checkout",
            HttpMethod.POST,
            jsonEntity(Map.of("paymentSessionId", UUID.randomUUID().toString()), customerToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, checkout.getStatusCode());
    assertEquals("CHECKOUT_OPEN", checkout.getBody().get("bookingStatus").asText());

    // Other customer cannot view booking
    ResponseEntity<String> forbidden =
        restTemplate.exchange(
            "/api/v1/bookings/" + b1, HttpMethod.GET, authHeaders(otherToken), String.class);
    assertEquals(HttpStatus.FORBIDDEN, forbidden.getStatusCode());

    // Verified payment COLLECTED -> CONFIRMED + CommitReservation + IssueTickets + FinalizeGuard
    ResponseEntity<JsonNode> collected =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b1 + "/payment-outcome",
            HttpMethod.POST,
            jsonEntity(
                Map.of("messageId", UUID.randomUUID(), "outcomeType", "COLLECTED"), serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, collected.getStatusCode());
    assertEquals("CONFIRMED", collected.getBody().get("bookingStatus").asText());

    // Ticketing verifies AVAILABLE before check-in close K
    ResponseEntity<JsonNode> avail =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b1 + "/entitlement-result",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", UUID.randomUUID(),
                    "resultType", "AVAILABLE",
                    "availableVerifiedAt", Instant.now().toString()),
                serviceToken),
            JsonNode.class);
    assertEquals("AVAILABLE", avail.getBody().get("fulfillmentStatus").asText());

    // CV-22: No-show refund MUST be rejected once tickets were verified AVAILABLE before K!
    ResponseEntity<JsonNode> noShowDenied =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b1 + "/entitlement-result",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", UUID.randomUUID(), "resultType", "UNAVAILABLE_AT_CHECKIN_CLOSE"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.CONFLICT, noShowDenied.getStatusCode());
    assertEquals("NO_SHOW_NON_REFUNDABLE", noShowDenied.getBody().get("errorCode").asText());

    // 2. CV-21: Confirmed booking WITHOUT usable entitlement before K gets exceptional full refund!
    UUID b2 = materializeBooking(customerId, perfId, serviceToken);
    restTemplate.exchange(
        "/api/v1/internal/bookings/" + b2 + "/payment-outcome",
        HttpMethod.POST,
        jsonEntity(
            Map.of("messageId", UUID.randomUUID(), "outcomeType", "COLLECTED"), serviceToken),
        JsonNode.class);
    ResponseEntity<JsonNode> cv21 =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b2 + "/entitlement-result",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", UUID.randomUUID(), "resultType", "UNAVAILABLE_AT_CHECKIN_CLOSE"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, cv21.getStatusCode());
    assertEquals("REFUND_PENDING", cv21.getBody().get("bookingStatus").asText());
    assertTrue(
        messagingPort.listOutboxEventsForBooking(b2).stream()
            .anyMatch(e -> "RequestFullRefund".equals(e.eventType())));

    // 3. CV-25: Unpaid withdrawal precedes late verified payment collection -> honors cancellation!
    UUID b3 = materializeBooking(customerId, perfId, serviceToken);
    ResponseEntity<JsonNode> withdraw =
        restTemplate.exchange(
            "/api/v1/bookings/" + b3 + "/withdraw",
            HttpMethod.POST,
            jsonEntity(Map.of("reason", "CHANGED_MIND"), customerToken),
            JsonNode.class);
    assertEquals(HttpStatus.ACCEPTED, withdraw.getStatusCode());
    assertTrue(withdraw.getBody().get("waitingForReleaseAuthorization").asBoolean());

    // Late verified collection wins during withdrawal -> MUST honor eligible withdrawal as
    // cancellation!
    ResponseEntity<JsonNode> lateCollect =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b3 + "/payment-outcome",
            HttpMethod.POST,
            jsonEntity(
                Map.of("messageId", UUID.randomUUID(), "outcomeType", "COLLECTED"), serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, lateCollect.getStatusCode());
    assertEquals("CANCELLATION_PENDING", lateCollect.getBody().get("bookingStatus").asText());
    assertTrue(lateCollect.getBody().get("honoredPriorWithdrawalIntent").asBoolean());
    List<BookingOutboxSummary> b3Outbox = messagingPort.listOutboxEventsForBooking(b3);
    assertTrue(
        b3Outbox.stream()
            .anyMatch(
                e ->
                    "BlockBookingEntitlement".equals(e.eventType())
                        && e.payloadJson()
                            .contains("\"cancellationType\":\"WITHDRAWAL_PRECEDED_COLLECTION\"")));

    // Ticketing confirms BLOCKED -> triggers RequestFullRefund -> RefundSettled -> REFUNDED
    restTemplate.exchange(
        "/api/v1/internal/bookings/" + b3 + "/entitlement-result",
        HttpMethod.POST,
        jsonEntity(Map.of("messageId", UUID.randomUUID(), "resultType", "BLOCKED"), serviceToken),
        JsonNode.class);
    ResponseEntity<JsonNode> settled =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b3 + "/refund-settled",
            HttpMethod.POST,
            jsonEntity(
                Map.of("messageId", UUID.randomUUID(), "providerRefundReference", "re_test_123"),
                serviceToken),
            JsonNode.class);
    assertEquals("REFUNDED", settled.getBody().get("bookingStatus").asText());

    // 4. CV-07/23: Release WITHOUT ReleaseAuthorizationId MUST fail; WITH ReleaseAuthorizationId
    // succeeds!
    UUID b4 = materializeBooking(customerId, perfId, serviceToken);
    ResponseEntity<JsonNode> unsafeRelease =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b4 + "/payment-outcome",
            HttpMethod.POST,
            jsonEntity(
                Map.of("messageId", UUID.randomUUID(), "outcomeType", "RELEASE_AUTHORIZED"),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.BAD_REQUEST, unsafeRelease.getStatusCode());
    assertEquals(
        "RELEASE_AUTHORIZATION_REQUIRED", unsafeRelease.getBody().get("errorCode").asText());

    ResponseEntity<JsonNode> safeRelease =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b4 + "/payment-outcome",
            HttpMethod.POST,
            jsonEntity(
                Map.of(
                    "messageId", UUID.randomUUID(),
                    "outcomeType", "RELEASE_AUTHORIZED",
                    "releaseAuthorizationId", UUID.randomUUID().toString()),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.OK, safeRelease.getStatusCode());
    assertEquals("UNPAID_CLOSED", safeRelease.getBody().get("bookingStatus").asText());

    // 5. CV-08/18/19: Quarantined outcome preserves hold without releasing!
    UUID b5 = materializeBooking(customerId, perfId, serviceToken);
    ResponseEntity<JsonNode> quarantined =
        restTemplate.exchange(
            "/api/v1/internal/bookings/" + b5 + "/payment-outcome",
            HttpMethod.POST,
            jsonEntity(
                Map.of("messageId", UUID.randomUUID(), "outcomeType", "QUARANTINED"), serviceToken),
            JsonNode.class);
    assertEquals("QUARANTINED", quarantined.getBody().get("bookingStatus").asText());
    assertFalse(
        messagingPort.listOutboxEventsForBooking(b5).stream()
            .anyMatch(e -> "ReleaseReservation".equals(e.eventType())));

    // 6. Customer booking list DAO returns all 5 bookings
    ResponseEntity<JsonNode> listResp =
        restTemplate.exchange(
            "/api/v1/bookings", HttpMethod.GET, authHeaders(customerToken), JsonNode.class);
    assertEquals(HttpStatus.OK, listResp.getStatusCode());
    assertEquals(5, listResp.getBody().get("bookings").size());

    // 7. Duplicate Authorization header returns 401
    HttpHeaders dupHeaders = new HttpHeaders();
    dupHeaders.add("Authorization", "Bearer " + customerToken);
    dupHeaders.add("Authorization", "Bearer " + otherToken);
    ResponseEntity<String> dupResp =
        restTemplate.exchange(
            "/api/v1/bookings", HttpMethod.GET, new HttpEntity<>(dupHeaders), String.class);
    assertEquals(HttpStatus.UNAUTHORIZED, dupResp.getStatusCode());
  }

  @Test
  void preservesMultiLineTotalsHonorsOrganizerCancelOnLateCollectionAndRunsSweepers() {
    UUID customerId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerA = UUID.randomUUID();
    UUID catA = UUID.randomUUID();
    UUID offerB = UUID.randomUUID();
    UUID catB = UUID.randomUUID();
    Instant now = Instant.now();

    // 1. Multi-line commercial consistency: 2x500k + 1x1200k = 2200k
    var multiRes =
        materializeBookingHandler.handle(
            new MaterializeBookingCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                customerId,
                eventId,
                perfId,
                campId,
                offerA,
                catA,
                2,
                500_000L,
                "VND",
                now.plusSeconds(600L),
                true,
                now.plusSeconds(3600L),
                now.plusSeconds(7200L),
                List.of(
                    new BookingLine(0, offerA, catA, 2, 500_000L, "VND"),
                    new BookingLine(1, offerB, catB, 1, 1_200_000L, "VND"))));
    assertEquals(2_200_000L, multiRes.totalAmountMinor());
    applyPaymentOutcomeHandler.handle(
        new ApplyPaymentOutcomeCommand(
            multiRes.bookingId(), UUID.randomUUID(), UUID.randomUUID(), "COLLECTED", null, ""));
    assertTrue(
        messagingPort.listOutboxEventsForBooking(multiRes.bookingId()).stream()
            .anyMatch(
                e ->
                    "IssueTickets".equals(e.eventType())
                        && e.payloadJson().contains(catA.toString())
                        && e.payloadJson().contains(catB.toString())));

    // 2. Organizer cancellation followed by late COLLECTED payment MUST NOT confirm!
    UUID cancelPerf = UUID.randomUUID();
    var lateBooking =
        materializeBookingHandler.handle(
            new MaterializeBookingCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                customerId,
                eventId,
                cancelPerf,
                campId,
                offerA,
                catA,
                1,
                500_000L,
                "VND",
                now.plusSeconds(600L),
                false,
                null,
                now.plusSeconds(7200L)));
    organizerCancellationHandler.handle(
        new HandleOrganizerCancellationCommand(
            cancelPerf, UUID.randomUUID(), UUID.randomUUID(), "ARTIST_CANCELLED"));
    var lateRes =
        applyPaymentOutcomeHandler.handle(
            new ApplyPaymentOutcomeCommand(
                lateBooking.bookingId(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                "COLLECTED",
                null,
                ""));
    assertEquals("CANCELLATION_PENDING", lateRes.bookingStatus());
    assertTrue(lateRes.honoredPriorWithdrawalIntent());
    assertTrue(
        messagingPort.listOutboxEventsForBooking(lateBooking.bookingId()).stream()
            .anyMatch(
                e ->
                    "BlockBookingEntitlement".equals(e.eventType())
                        && e.payloadJson().contains("\"cancellationType\":\"ORGANIZER\"")));

    // 3. Expired unpaid booking sweeper requests ClosePaymentInitiation (never direct Release)
    var expiredBooking =
        materializeBookingHandler.handle(
            new MaterializeBookingCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                customerId,
                eventId,
                perfId,
                campId,
                offerA,
                catA,
                1,
                300_000L,
                "VND",
                now.minusSeconds(60L),
                false,
                null,
                now.plusSeconds(7200L)));
    var swept = sweepExpiredCheckoutsHandler.handle(new SweepExpiredCheckoutsCommand(50));
    assertTrue(swept.sweptCount() >= 1);
    List<BookingOutboxSummary> expOutbox =
        messagingPort.listOutboxEventsForBooking(expiredBooking.bookingId());
    assertTrue(expOutbox.stream().anyMatch(e -> "ClosePaymentInitiation".equals(e.eventType())));
    assertFalse(expOutbox.stream().anyMatch(e -> "ReleaseReservation".equals(e.eventType())));

    // 4. Cutoff-K sweeper refunds paid booking that never reached AVAILABLE before K
    var pastK =
        materializeBookingHandler.handle(
            new MaterializeBookingCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                customerId,
                eventId,
                perfId,
                campId,
                offerA,
                catA,
                1,
                400_000L,
                "VND",
                now.plusSeconds(600L),
                false,
                null,
                now.minusSeconds(30L)));
    applyPaymentOutcomeHandler.handle(
        new ApplyPaymentOutcomeCommand(
            pastK.bookingId(), UUID.randomUUID(), UUID.randomUUID(), "COLLECTED", null, ""));
    var kSwept =
        sweepCheckInCloseExceptionsHandler.handle(new SweepCheckInCloseExceptionsCommand(50));
    assertTrue(kSwept.refundedCount() >= 1);
    // AUD-15 / CV-10: Cutoff-K sweeper MUST request BlockBookingEntitlement first and NOT emit
    // RequestFullRefund until Ticketing durably confirms BLOCKED.
    List<BookingOutboxSummary> preBlockOutbox =
        messagingPort.listOutboxEventsForBooking(pastK.bookingId());
    assertTrue(
        preBlockOutbox.stream().anyMatch(e -> "BlockBookingEntitlement".equals(e.eventType())));
    assertFalse(preBlockOutbox.stream().anyMatch(e -> "RequestFullRefund".equals(e.eventType())));

    entitlementResultHandler.handle(
        new HandleEntitlementResultCommand(
            pastK.bookingId(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            "BLOCKED",
            null,
            "TICKETS_UNAVAILABLE_AT_CHECKIN_CLOSE"));
    assertTrue(
        messagingPort.listOutboxEventsForBooking(pastK.bookingId()).stream()
            .anyMatch(e -> "RequestFullRefund".equals(e.eventType())));
  }

  @Test
  void relaysCommitReservationStrictlyBeforeFinalizeReservationGuardWithIdenticalTimestamp() {
    UUID customerId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    Instant now = Instant.now();

    // Mark any prior test rows published so findClaimableBatch inspects only fresh rows.
    for (BookingOutboxJpaEntity existing : outboxRepository.findAll()) {
      existing.markPublished(now);
      outboxRepository.save(existing);
    }

    // Across 10 independent bookings (random UUIDv4 outbox IDs, identical occurred_at per booking),
    // CommitReservation MUST ALWAYS precede FinalizeReservationGuard in claim order.
    for (int i = 0; i < 10; i++) {
      var booking =
          materializeBookingHandler.handle(
              new MaterializeBookingCommand(
                  UUID.randomUUID(),
                  UUID.randomUUID(),
                  UUID.randomUUID(),
                  customerId,
                  eventId,
                  perfId,
                  campId,
                  offerId,
                  catId,
                  1,
                  500_000L,
                  "VND",
                  now.plusSeconds(600L),
                  false,
                  null,
                  now.plusSeconds(7200L)));
      applyPaymentOutcomeHandler.handle(
          new ApplyPaymentOutcomeCommand(
              booking.bookingId(), UUID.randomUUID(), UUID.randomUUID(), "COLLECTED", null, ""));

      List<BookingOutboxJpaEntity> claimed =
          outboxRepository.findClaimableBatch(Instant.now().plusSeconds(60));
      List<String> invTypesForBooking =
          claimed.stream()
              .filter(
                  e ->
                      booking.bookingId().equals(e.getAggregateId())
                          && "inventory.commands.fifo".equals(e.getTopicOrQueue()))
              .map(BookingOutboxJpaEntity::getEventType)
              .toList();
      assertEquals(
          List.of("CommitReservation", "FinalizeReservationGuard"),
          invTypesForBooking,
          "CommitReservation must always be claimed before FinalizeReservationGuard on iteration "
              + i);

      for (BookingOutboxJpaEntity row : claimed) {
        row.markPublished(now);
        outboxRepository.save(row);
      }
    }

    // Debezium CDC starvation regression: 30 older PENDING KAFKA rows must NEVER starve SQS rows!
    Instant past = now.minusSeconds(60);
    for (int i = 0; i < 30; i++) {
      messagingPort.enqueueOutbox(
          UUID.randomUUID(),
          "Booking",
          UUID.randomUUID(),
          1L,
          "BookingMaterialized",
          "KAFKA",
          "booking.events",
          "k-" + i,
          UUID.randomUUID(),
          UUID.randomUUID(),
          "{}",
          past);
    }
    UUID targetBookingId = UUID.randomUUID();
    messagingPort.enqueueOutbox(
        UUID.randomUUID(),
        "Booking",
        targetBookingId,
        1L,
        "RequestFullRefund",
        "SQS",
        "payment.commands.fifo",
        "booking:" + targetBookingId,
        UUID.randomUUID(),
        UUID.randomUUID(),
        "{}",
        now);
    List<BookingOutboxJpaEntity> sqsClaimed =
        outboxRepository.findClaimableSqsBatch(Instant.now().plusSeconds(60));
    assertTrue(
        sqsClaimed.stream()
            .anyMatch(
                e ->
                    targetBookingId.equals(e.getAggregateId())
                        && "RequestFullRefund".equals(e.getEventType())),
        "findClaimableSqsBatch must not be starved by >25 PENDING KAFKA rows");
  }

  @Test
  @SuppressWarnings("unchecked")
  void preservesPerGroupCommitOrderAcrossTwoConcurrentWorkersUnderClockSkew() throws Exception {
    UUID bookingId = UUID.randomUUID();
    String groupKey = "reservation:" + UUID.randomUUID();
    Instant now = Instant.now();
    // Simulate clock skew: second committed row carries an EARLIER occurred_at than the first!
    transactionRunner.execute(
        () -> {
          messagingPort.enqueueOutbox(
              UUID.randomUUID(),
              "Booking",
              bookingId,
              1L,
              "CommitReservation",
              "SQS",
              "inventory.commands.fifo",
              groupKey,
              UUID.randomUUID(),
              bookingId,
              "{\"bookingId\":\"" + bookingId + "\"}",
              now.plusSeconds(30));
          messagingPort.enqueueOutbox(
              UUID.randomUUID(),
              "Booking",
              bookingId,
              1L,
              "FinalizeReservationGuard",
              "SQS",
              "inventory.commands.fifo",
              groupKey,
              UUID.randomUUID(),
              bookingId,
              "{\"bookingId\":\"" + bookingId + "\"}",
              now.minusSeconds(30));
          return null;
        });

    SqsClient sqs = Mockito.mock(SqsClient.class);
    Mockito.when(sqs.getQueueUrl(Mockito.any(GetQueueUrlRequest.class)))
        .thenAnswer(
            inv ->
                GetQueueUrlResponse.builder()
                    .queueUrl(
                        "http://sqs/" + inv.getArgument(0, GetQueueUrlRequest.class).queueName())
                    .build());
    List<String> sentOrder = Collections.synchronizedList(new ArrayList<>());
    Mockito.when(sqs.sendMessage(Mockito.any(SendMessageRequest.class)))
        .thenAnswer(
            inv -> {
              SendMessageRequest req = inv.getArgument(0, SendMessageRequest.class);
              if (groupKey.equals(req.messageGroupId())) {
                JsonNode node = objectMapper.readTree(req.messageBody());
                sentOrder.add(node.path("commandType").asText());
              }
              return SendMessageResponse.builder().messageId(UUID.randomUUID().toString()).build();
            });
    KafkaTemplate<String, String> kafka = Mockito.mock(KafkaTemplate.class);

    BookingMessagingRuntimeWorker workerA =
        new BookingMessagingRuntimeWorker(
            false,
            false,
            "worker-a",
            outboxRepository,
            sqsCursorRepository,
            kafkaOutboxRepository,
            kafkaCursorRepository,
            groupBarrierRepository,
            retryStateRepository,
            deadLetterRepository,
            leaseRepository,
            transactionRunner,
            materializeBookingHandler,
            applyPaymentOutcomeHandler,
            entitlementResultHandler,
            organizerCancellationHandler,
            refundSettledHandler,
            sweepExpiredCheckoutsHandler,
            sweepCheckInCloseExceptionsHandler,
            sqs,
            kafka,
            objectMapper,
            clock,
            "booking-commands.fifo",
            "booking-replies.fifo",
            "ticketing.booking.events.v1",
            "");
    BookingMessagingRuntimeWorker workerB =
        new BookingMessagingRuntimeWorker(
            false,
            false,
            "worker-b",
            outboxRepository,
            sqsCursorRepository,
            kafkaOutboxRepository,
            kafkaCursorRepository,
            groupBarrierRepository,
            retryStateRepository,
            deadLetterRepository,
            leaseRepository,
            transactionRunner,
            materializeBookingHandler,
            applyPaymentOutcomeHandler,
            entitlementResultHandler,
            organizerCancellationHandler,
            refundSettledHandler,
            sweepExpiredCheckoutsHandler,
            sweepCheckInCloseExceptionsHandler,
            sqs,
            kafka,
            objectMapper,
            clock,
            "booking-commands.fifo",
            "booking-replies.fifo",
            "ticketing.booking.events.v1",
            "");

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      CountDownLatch start = new CountDownLatch(1);
      Future<?> f1 =
          pool.submit(
              () -> {
                start.await();
                workerA.relayOutbox();
                return null;
              });
      Future<?> f2 =
          pool.submit(
              () -> {
                start.await();
                workerB.relayOutbox();
                return null;
              });
      start.countDown();
      f1.get(10, TimeUnit.SECONDS);
      f2.get(10, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertEquals(
        List.of("CommitReservation", "FinalizeReservationGuard"),
        sentOrder,
        "Multi-worker 3-phase cursor relay MUST strictly preserve commit order even under clock skew");
    var cursor = sqsCursorRepository.findById(groupKey).orElseThrow();
    assertEquals(2L, cursor.getLastPublishedSeq());
    assertTrue(cursor.getFenceToken() >= 1L);
  }

  private UUID materializeBooking(UUID customerId, UUID perfId, String serviceToken) {
    Instant now = Instant.now();
    ResponseEntity<JsonNode> resp =
        restTemplate.exchange(
            "/api/v1/internal/bookings/materialize",
            HttpMethod.POST,
            jsonEntity(
                Map.ofEntries(
                    Map.entry("messageId", UUID.randomUUID().toString()),
                    Map.entry("reservationId", UUID.randomUUID().toString()),
                    Map.entry("customerId", customerId.toString()),
                    Map.entry("eventId", UUID.randomUUID().toString()),
                    Map.entry("performanceId", perfId.toString()),
                    Map.entry("campaignId", UUID.randomUUID().toString()),
                    Map.entry("offerId", UUID.randomUUID().toString()),
                    Map.entry("categoryId", UUID.randomUUID().toString()),
                    Map.entry("quantity", 2),
                    Map.entry("unitPriceMinor", 750_000L),
                    Map.entry("currency", "VND"),
                    Map.entry("checkoutDeadline", now.plusSeconds(600L).toString()),
                    Map.entry("cancellationEnabled", true),
                    Map.entry("cancellationDeadline", now.plusSeconds(3600L).toString()),
                    Map.entry("checkInClosesAt", now.plusSeconds(7200L).toString())),
                serviceToken),
            JsonNode.class);
    assertEquals(HttpStatus.CREATED, resp.getStatusCode());
    return UUID.fromString(resp.getBody().get("bookingId").asText());
  }

  private HttpEntity<Void> authHeaders(String token) {
    HttpHeaders h = new HttpHeaders();
    h.setBearerAuth(token);
    return new HttpEntity<>(h);
  }

  private HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body, String token) {
    HttpHeaders h = new HttpHeaders();
    h.setContentType(MediaType.APPLICATION_JSON);
    h.setBearerAuth(token);
    return new HttpEntity<>(body, h);
  }

  private String signToken(UUID userId, List<String> roles) throws Exception {
    Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
    String header =
        enc.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
    Map<String, Object> claims = new LinkedHashMap<>();
    claims.put("iss", "ticketing-identity-service");
    claims.put("aud", "ticketing-api");
    claims.put("sub", userId.toString());
    claims.put("roles", roles);
    claims.put("exp", Instant.now().plusSeconds(600).getEpochSecond());
    String payload = enc.encodeToString(objectMapper.writeValueAsBytes(claims));
    Signature sig = Signature.getInstance("SHA256withRSA");
    sig.initSign(TEST_KEY_PAIR.getPrivate());
    sig.update((header + "." + payload).getBytes(StandardCharsets.US_ASCII));
    return header + "." + payload + "." + enc.encodeToString(sig.sign());
  }

  private static KeyPair generateRsaKeyPair() {
    try {
      KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
      gen.initialize(2048);
      return gen.generateKeyPair();
    } catch (Exception ex) {
      throw new IllegalStateException(ex);
    }
  }
}
