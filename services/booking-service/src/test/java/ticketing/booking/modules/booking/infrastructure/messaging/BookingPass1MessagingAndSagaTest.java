package ticketing.booking.modules.booking.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeCommand;
import ticketing.booking.modules.booking.application.commands.applypaymentoutcome.ApplyPaymentOutcomeHandler;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultCommand;
import ticketing.booking.modules.booking.application.commands.handleentitlementresult.HandleEntitlementResultHandler;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationCommand;
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingCommand;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsHandler;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsHandler;
import ticketing.booking.modules.booking.application.models.BookingOutboxSummary;
import ticketing.booking.modules.booking.application.models.OrganizerCancellationCursor;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.infrastructure.observability.MicrometerBookingMetricsAdapter;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingInboxDeadLetterJpaEntity;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.BookingOutboxGroupCursorJpaEntity;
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

final class BookingPass1MessagingAndSagaTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2027-01-10T10:00:00Z"), ZoneOffset.UTC);

  @Test
  void shortCircuitsSameGroupTailMessageOnTransientFailureAndQuarantinesUnknownCommand() {
    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenAnswer(
            inv ->
                GetQueueUrlResponse.builder()
                    .queueUrl("http://sqs/" + ((GetQueueUrlRequest) inv.getArgument(0)).queueName())
                    .build());

    UUID b1 = UUID.randomUUID();
    UUID b2 = UUID.randomUUID();
    String groupA = "booking:" + b1;
    String groupB = "booking:" + b2;

    Message m1TransientFail =
        Message.builder()
            .messageId("m1")
            .receiptHandle("rh-1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, groupA))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"RefundSettled\",\"payload\":{\"bookingId\":\""
                    + b1
                    + "\",\"providerRefundReference\":\"re_1\"}}")
            .build();
    Message m2SameGroupTail =
        Message.builder()
            .messageId("m2")
            .receiptHandle("rh-2")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, groupA))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"BookingTicketsAvailable\",\"payload\":{\"bookingId\":\""
                    + b1
                    + "\"}}")
            .build();
    Message m3UnknownPoison =
        Message.builder()
            .messageId("m3")
            .receiptHandle("rh-3")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, groupB))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"UnknownContractEvent\",\"payload\":{\"bookingId\":\""
                    + b2
                    + "\"}}")
            .build();

    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder()
                .messages(m1TransientFail, m2SameGroupTail, m3UnknownPoison)
                .build());

    HandleRefundSettledHandler refundHandler = mock(HandleRefundSettledHandler.class);
    when(refundHandler.handle(any())).thenThrow(new IllegalStateException("Transient DB timeout"));
    HandleEntitlementResultHandler entHandler = mock(HandleEntitlementResultHandler.class);

    SpringDataBookingInboxGroupBarrierRepository barrierRepo =
        mock(SpringDataBookingInboxGroupBarrierRepository.class);
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);
    SpringDataBookingInboxRetryStateRepository retryRepo =
        mock(SpringDataBookingInboxRetryStateRepository.class);
    when(retryRepo.incrementAttempt(any(), anyString(), anyString(), any())).thenReturn(1);
    SpringDataBookingInboxDeadLetterRepository dlqRepo =
        mock(SpringDataBookingInboxDeadLetterRepository.class);

    BookingMessagingRuntimeWorker worker =
        buildWorker(
            sqs,
            mock(SpringDataBookingOutboxRepository.class),
            mock(SpringDataBookingOutboxGroupCursorRepository.class),
            barrierRepo,
            retryRepo,
            dlqRepo,
            mock(MaterializeBookingHandler.class),
            mock(ApplyPaymentOutcomeHandler.class),
            entHandler,
            mock(HandleOrganizerCancellationHandler.class),
            refundHandler,
            directTx());

    worker.pollQueue("booking-commands.fifo");

    // AUD-02: m2 in failed groupA MUST NOT execute and MUST NOT be deleted; visibility reset to 0!
    verify(entHandler, never()).handle(any());
    verify(sqs, never())
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl("http://sqs/booking-commands.fifo")
                .receiptHandle("rh-1")
                .build());
    verify(sqs, never())
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl("http://sqs/booking-commands.fifo")
                .receiptHandle("rh-2")
                .build());
    verify(sqs)
        .changeMessageVisibility(
            ChangeMessageVisibilityRequest.builder()
                .queueUrl("http://sqs/booking-commands.fifo")
                .receiptHandle("rh-2")
                .visibilityTimeout(0)
                .build());

    // AUD-02: Unknown command m3 in groupB MUST fail closed -> quarantine groupB & stage DLQ!
    verify(barrierRepo)
        .quarantineGroup(eq(groupB), any(), eq("UnknownContractEvent"), anyString(), any());
    verify(dlqRepo).saveAndFlush(any(BookingInboxDeadLetterJpaEntity.class));
    verify(sqs)
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl("http://sqs/booking-commands.fifo")
                .receiptHandle("rh-3")
                .build());

    // Subsequent dependent command in quarantined groupB MUST NOT execute; staged in dead letters!
    when(barrierRepo.isGroupQuarantined(groupB)).thenReturn(true);
    Message m4Dependent =
        Message.builder()
            .messageId("m4")
            .receiptHandle("rh-4")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, groupB))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"BookingTicketsAvailable\",\"payload\":{\"bookingId\":\""
                    + b2
                    + "\"}}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(m4Dependent).build());
    worker.pollQueue("booking-commands.fifo");
    verify(entHandler, never()).handle(any());
    verify(dlqRepo, times(2)).saveAndFlush(any(BookingInboxDeadLetterJpaEntity.class));
  }

  @Test
  void routesCv21BookingTicketsUnavailableAfterCloseToExceptionalRefund() {
    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/booking-commands.fifo").build());

    UUID bookingId = UUID.randomUUID();
    Message cv21Msg =
        Message.builder()
            .messageId("cv21-1")
            .receiptHandle("rh-cv21")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingId))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"eventType\":\"BookingTicketsUnavailableAfterClose\","
                    + "\"payload\":{\"bookingId\":\""
                    + bookingId
                    + "\",\"resultType\":\"UNAVAILABLE_AFTER_CLOSE\",\"reason\":\"CHECKIN_CLOSED\"}}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(cv21Msg).build());

    SpringDataBookingInboxGroupBarrierRepository barrierRepo =
        mock(SpringDataBookingInboxGroupBarrierRepository.class);
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);
    HandleEntitlementResultHandler entHandler = mock(HandleEntitlementResultHandler.class);

    BookingMessagingRuntimeWorker worker =
        buildWorker(
            sqs,
            mock(SpringDataBookingOutboxRepository.class),
            mock(SpringDataBookingOutboxGroupCursorRepository.class),
            barrierRepo,
            mock(SpringDataBookingInboxRetryStateRepository.class),
            mock(SpringDataBookingInboxDeadLetterRepository.class),
            mock(MaterializeBookingHandler.class),
            mock(ApplyPaymentOutcomeHandler.class),
            entHandler,
            mock(HandleOrganizerCancellationHandler.class),
            mock(HandleRefundSettledHandler.class),
            directTx());

    worker.pollQueue("booking-commands.fifo");

    ArgumentCaptor<HandleEntitlementResultCommand> cap =
        ArgumentCaptor.forClass(HandleEntitlementResultCommand.class);
    verify(entHandler).handle(cap.capture());
    assertEquals(bookingId, cap.getValue().bookingId());
    assertEquals("UNAVAILABLE_AFTER_CLOSE", cap.getValue().resultType());
    verify(sqs)
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl("http://sqs/booking-commands.fifo")
                .receiptHandle("rh-cv21")
                .build());
  }

  @Test
  void relaysOutboxOutsideDbTransactionAndHaltsGroupOnFirstFailure() {
    AtomicBoolean insideTx = new AtomicBoolean(false);
    AtomicBoolean sqsCalledOutsideTx = new AtomicBoolean(false);
    TransactionRunner tx =
        new TransactionRunner() {
          @Override
          public <T> T execute(Supplier<T> work) {
            insideTx.set(true);
            try {
              return work.get();
            } finally {
              insideTx.set(false);
            }
          }
        };

    String groupKey = "reservation:" + UUID.randomUUID();
    BookingOutboxGroupCursorJpaEntity cursor = mock(BookingOutboxGroupCursorJpaEntity.class);
    when(cursor.getGroupKey()).thenReturn(groupKey);
    when(cursor.getLastPublishedSeq()).thenReturn(0L);
    when(cursor.getLastIssuedSeq()).thenReturn(2L);
    when(cursor.getFenceToken()).thenReturn(7L);
    when(cursor.getAttemptCount()).thenReturn(0);

    BookingOutboxJpaEntity row1 =
        new BookingOutboxJpaEntity(
            UUID.randomUUID(),
            "Booking",
            UUID.randomUUID(),
            1L,
            "CommitReservation",
            "SQS",
            "inventory.commands.fifo",
            groupKey,
            1L,
            UUID.randomUUID(),
            UUID.randomUUID(),
            "{\"ok\":true}",
            FIXED_CLOCK.instant());
    BookingOutboxJpaEntity row2 =
        new BookingOutboxJpaEntity(
            UUID.randomUUID(),
            "Booking",
            UUID.randomUUID(),
            1L,
            "FinalizeReservationGuard",
            "SQS",
            "inventory.commands.fifo",
            groupKey,
            2L,
            UUID.randomUUID(),
            UUID.randomUUID(),
            "{\"ok\":true}",
            FIXED_CLOCK.instant());

    SpringDataBookingOutboxGroupCursorRepository cursorRepo =
        mock(SpringDataBookingOutboxGroupCursorRepository.class);
    when(cursorRepo.claimReadyGroups(anyString(), any(), any(), anyInt()))
        .thenReturn(List.of(cursor));
    SpringDataBookingOutboxRepository outboxRepo = mock(SpringDataBookingOutboxRepository.class);
    when(outboxRepo.findContiguousPendingForGroup(groupKey, 0L, 2L, 25))
        .thenReturn(List.of(row1, row2));

    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/inventory-commands.fifo").build());
    when(sqs.sendMessage(any(SendMessageRequest.class)))
        .thenAnswer(
            inv -> {
              sqsCalledOutsideTx.set(!insideTx.get());
              throw new RuntimeException("SQS transient throttle on seq=1");
            });

    BookingMessagingRuntimeWorker worker =
        buildWorker(
            sqs,
            outboxRepo,
            cursorRepo,
            mock(SpringDataBookingInboxGroupBarrierRepository.class),
            mock(SpringDataBookingInboxRetryStateRepository.class),
            mock(SpringDataBookingInboxDeadLetterRepository.class),
            mock(MaterializeBookingHandler.class),
            mock(ApplyPaymentOutcomeHandler.class),
            mock(HandleEntitlementResultHandler.class),
            mock(HandleOrganizerCancellationHandler.class),
            mock(HandleRefundSettledHandler.class),
            tx);

    worker.relayOutbox();

    // AUD-01: Broker RPC executed strictly outside DB transaction & stopped after seq=1 failure!
    assertTrue(sqsCalledOutsideTx.get(), "SQS sendMessage MUST run outside DB transaction");
    verify(sqs, times(1)).sendMessage(any(SendMessageRequest.class));
    verify(outboxRepo, never()).markPublishedUpTo(anyString(), anyLong(), any());
    verify(cursorRepo).recordGroupFailure(eq(groupKey), eq(7L), eq(0L), any(), anyString(), eq(20));
  }

  @Test
  void
      resumesOrganizerCancellationAfterMidPageCrashWithoutPrematureInboxCommitAndEmitsCanonicalKafkaAndMetrics()
          throws Exception {
    UUID perfId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID campId = UUID.randomUUID();
    UUID offerId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    Instant now = FIXED_CLOCK.instant();

    Map<UUID, Booking> store = new HashMap<>();
    Map<UUID, CancellationIntent> intents = new HashMap<>();
    Set<UUID> inbox = new HashSet<>();
    List<BookingOutboxSummary> outbox = new ArrayList<>();
    Map<UUID, OrganizerCancellationCursor> cursors = new HashMap<>();

    BookingRepository repo =
        new BookingRepository() {
          @Override
          public Optional<Booking> findById(UUID bookingId) {
            return Optional.ofNullable(store.get(bookingId));
          }

          @Override
          public Optional<Booking> findByIdForUpdate(UUID bookingId) {
            return Optional.ofNullable(store.get(bookingId));
          }

          @Override
          public Optional<Booking> findByReservationId(UUID reservationId) {
            return store.values().stream()
                .filter(b -> b.reservationId().equals(reservationId))
                .findFirst();
          }

          @Override
          public List<Booking> findByPerformanceId(UUID performanceId) {
            return store.values().stream()
                .filter(b -> b.performanceId().equals(performanceId))
                .sorted(Comparator.comparing(Booking::id))
                .toList();
          }

          @Override
          public List<Booking> findByPerformanceIdPage(
              UUID performanceId, UUID afterBookingId, int pageSize) {
            return store.values().stream()
                .filter(b -> b.performanceId().equals(performanceId))
                .filter(b -> afterBookingId == null || b.id().compareTo(afterBookingId) > 0)
                .sorted(Comparator.comparing(Booking::id))
                .limit(pageSize)
                .toList();
          }

          @Override
          public List<Booking> findExpiredUnpaidBookings(Instant t, int limit) {
            return List.of();
          }

          @Override
          public List<Booking> findUnavailableAtCheckInCloseBookings(Instant t, int limit) {
            return List.of();
          }

          @Override
          public Booking save(Booking booking) {
            store.put(booking.id(), booking);
            return booking;
          }

          @Override
          public Optional<CancellationIntent> findCancellationIntent(UUID bookingId) {
            return Optional.ofNullable(intents.get(bookingId));
          }

          @Override
          public CancellationIntent saveCancellationIntent(CancellationIntent intent) {
            intents.put(intent.bookingId(), intent);
            return intent;
          }
        };

    AtomicInteger saveCursorCalls = new AtomicInteger(0);
    BookingMessagingPort messaging =
        new BookingMessagingPort() {
          @Override
          public boolean recordInboxOnce(
              UUID messageId, String producer, UUID operationId, String messageType, Instant t) {
            return inbox.add(messageId);
          }

          @Override
          public void appendTimeline(
              UUID eventId, UUID bookingId, String eventType, String detail, Instant t) {}

          @Override
          public void enqueueOutbox(
              UUID id,
              String aggregateType,
              UUID aggregateId,
              long aggregateVersion,
              String eventType,
              String destinationType,
              String topicOrQueue,
              String partitionOrGroupKey,
              UUID operationId,
              UUID correlationId,
              String payloadJson,
              Instant t) {
            outbox.add(
                new BookingOutboxSummary(
                    id,
                    eventType,
                    destinationType,
                    topicOrQueue,
                    partitionOrGroupKey,
                    payloadJson,
                    t));
          }

          @Override
          public List<BookingOutboxSummary> listOutboxEventsForBooking(UUID bookingId) {
            return List.copyOf(outbox);
          }

          @Override
          public Optional<OrganizerCancellationCursor> findOrganizerCancellationCursorForUpdate(
              UUID performanceId) {
            return Optional.ofNullable(cursors.get(performanceId));
          }

          @Override
          public void saveOrganizerCancellationCursor(
              UUID performanceId,
              UUID operationId,
              UUID lastBookingId,
              boolean completed,
              Instant t) {
            if (saveCursorCalls.incrementAndGet() == 2) {
              throw new IllegalStateException("Simulated crash on page 2 of 3");
            }
            cursors.put(
                performanceId,
                new OrganizerCancellationCursor(
                    performanceId, operationId, lastBookingId, completed, t));
          }
        };

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MicrometerBookingMetricsAdapter metrics = new MicrometerBookingMetricsAdapter(registry);
    MaterializeBookingHandler materialize =
        new MaterializeBookingHandler(
            repo, messaging, UUID::randomUUID, directTx(), FIXED_CLOCK, metrics);
    ApplyPaymentOutcomeHandler paymentOutcome =
        new ApplyPaymentOutcomeHandler(
            repo, messaging, UUID::randomUUID, directTx(), FIXED_CLOCK, metrics);

    // Create 5 paid bookings so pageSize=2 spans 3 pages!
    for (int i = 0; i < 5; i++) {
      var mat =
          materialize.handle(
              new MaterializeBookingCommand(
                  UUID.randomUUID(),
                  UUID.randomUUID(),
                  UUID.randomUUID(),
                  UUID.randomUUID(),
                  eventId,
                  perfId,
                  campId,
                  offerId,
                  catId,
                  1,
                  250_000L,
                  "VND",
                  now.plusSeconds(600),
                  true,
                  now.plusSeconds(1200),
                  now.plusSeconds(3600)));
      paymentOutcome.handle(
          new ApplyPaymentOutcomeCommand(
              mat.bookingId(), UUID.randomUUID(), UUID.randomUUID(), "COLLECTED", null, ""));
    }

    // AUD-04 + AUD-13: Verify BookingConfirmed Kafka payload has canonical fields & metrics
    // incremented!
    ObjectMapper mapper = new ObjectMapper();
    BookingOutboxSummary confirmedKafka =
        outbox.stream()
            .filter(
                e ->
                    "BookingConfirmed".equals(e.eventType()) && "KAFKA".equals(e.destinationType()))
            .findFirst()
            .orElseThrow();
    JsonNode confirmedJson = mapper.readTree(confirmedKafka.payloadJson());
    assertEquals("CONFIRMED", confirmedJson.get("bookingStatus").asText());
    assertEquals("COLLECTED", confirmedJson.get("paymentStatus").asText());
    assertEquals("ISSUANCE_REQUESTED", confirmedJson.get("fulfillmentStatus").asText());
    assertTrue(confirmedJson.hasNonNull("customerId"));
    assertTrue(confirmedJson.get("sourceVersion").asLong() >= 1L);
    assertEquals(
        5.0,
        registry.get("ticketing_booking_transitions").tag("status", "CONFIRMED").counter().count());

    // AUD-05: Verify per-reservation / per-booking narrowed SQS FIFO group keys!
    assertTrue(
        outbox.stream()
            .filter(e -> "CommitReservation".equals(e.eventType()))
            .allMatch(e -> e.partitionOrGroupKey().startsWith("reservation:")));
    assertTrue(
        outbox.stream()
            .filter(e -> "IssueTickets".equals(e.eventType()))
            .allMatch(e -> e.partitionOrGroupKey().startsWith("booking:")));

    // AUD-03: Organizer cancellation crashes on page 2 -> inbox NOT recorded -> retry finishes all
    // 5!
    HandleOrganizerCancellationHandler cancelHandler =
        new HandleOrganizerCancellationHandler(
            repo, messaging, UUID::randomUUID, directTx(), FIXED_CLOCK, metrics, 2);
    UUID cancelMsgId = UUID.randomUUID();
    UUID cancelOpId = UUID.randomUUID();

    assertThrows(
        IllegalStateException.class,
        () ->
            cancelHandler.handle(
                new HandleOrganizerCancellationCommand(perfId, cancelMsgId, cancelOpId, "STORM")));
    assertFalse(inbox.contains(cancelMsgId), "Inbox MUST NOT be committed before final page");

    var retryResult =
        cancelHandler.handle(
            new HandleOrganizerCancellationCommand(perfId, cancelMsgId, cancelOpId, "STORM"));
    assertFalse(retryResult.duplicateDelivery());
    assertTrue(inbox.contains(cancelMsgId), "Inbox MUST be committed on final page");
    assertTrue(
        store.values().stream()
            .allMatch(b -> b.bookingStatus() == BookingStatus.CANCELLATION_PENDING),
        "All 5 bookings across all 3 pages must be cancelled after retry");

    // Duplicate delivery after completion returns duplicateDelivery=true
    var dupResult =
        cancelHandler.handle(
            new HandleOrganizerCancellationCommand(perfId, cancelMsgId, cancelOpId, "STORM"));
    assertTrue(dupResult.duplicateDelivery());
  }

  private static BookingMessagingRuntimeWorker buildWorker(
      SqsClient sqs,
      SpringDataBookingOutboxRepository outboxRepo,
      SpringDataBookingOutboxGroupCursorRepository cursorRepo,
      SpringDataBookingInboxGroupBarrierRepository barrierRepo,
      SpringDataBookingInboxRetryStateRepository retryRepo,
      SpringDataBookingInboxDeadLetterRepository dlqRepo,
      MaterializeBookingHandler materializeHandler,
      ApplyPaymentOutcomeHandler paymentOutcomeHandler,
      HandleEntitlementResultHandler entitlementResultHandler,
      HandleOrganizerCancellationHandler organizerCancellationHandler,
      HandleRefundSettledHandler refundSettledHandler,
      TransactionRunner tx) {
    @SuppressWarnings("unchecked")
    KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    return new BookingMessagingRuntimeWorker(
        false,
        false,
        "booking-test-worker",
        outboxRepo,
        cursorRepo,
        mock(SpringDataBookingKafkaOutboxRepository.class),
        mock(SpringDataBookingKafkaOutboxCursorRepository.class),
        barrierRepo,
        retryRepo,
        dlqRepo,
        mock(SpringDataBookingSchedulerLeaseRepository.class),
        tx,
        materializeHandler,
        paymentOutcomeHandler,
        entitlementResultHandler,
        organizerCancellationHandler,
        refundSettledHandler,
        mock(SweepExpiredCheckoutsHandler.class),
        mock(SweepCheckInCloseExceptionsHandler.class),
        sqs,
        kafkaTemplate,
        new ObjectMapper(),
        FIXED_CLOCK,
        "booking-commands.fifo",
        "booking-replies.fifo",
        "ticketing.booking.events.v1",
        null);
  }

  private static TransactionRunner directTx() {
    return new TransactionRunner() {
      @Override
      public <T> T execute(Supplier<T> work) {
        return work.get();
      }
    };
  }
}
