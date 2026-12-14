package ticketing.booking.modules.booking.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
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
import ticketing.booking.modules.booking.application.commands.handleorganizercancellation.HandleOrganizerCancellationHandler;
import ticketing.booking.modules.booking.application.commands.handlerefundsettled.HandleRefundSettledHandler;
import ticketing.booking.modules.booking.application.commands.materializebooking.MaterializeBookingHandler;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsCommand;
import ticketing.booking.modules.booking.application.commands.sweepcheckincloseexceptions.SweepCheckInCloseExceptionsHandler;
import ticketing.booking.modules.booking.application.commands.sweepexpiredcheckouts.SweepExpiredCheckoutsHandler;
import ticketing.booking.modules.booking.application.ports.outbound.BookingMessagingPort;
import ticketing.booking.modules.booking.application.ports.outbound.BookingRepository;
import ticketing.booking.modules.booking.domain.aggregates.Booking;
import ticketing.booking.modules.booking.domain.entities.CancellationIntent;
import ticketing.booking.modules.booking.domain.valueobjects.BookingLine;
import ticketing.booking.modules.booking.domain.valueobjects.BookingStatus;
import ticketing.booking.modules.booking.domain.valueobjects.CancellationIntentType;
import ticketing.booking.modules.booking.domain.valueobjects.FulfillmentStatus;
import ticketing.booking.modules.booking.domain.valueobjects.PaymentStatus;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxDeadLetterRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxGroupBarrierRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingInboxRetryStateRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingKafkaOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxGroupCursorRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingOutboxRepository;
import ticketing.booking.modules.booking.infrastructure.persistence.postgres.SpringDataBookingSchedulerLeaseRepository;
import ticketing.booking.sharedkernel.transaction.TransactionRunner;

final class BookingPass3SagaAndRescheduleTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final TransactionRunner DIRECT_TX =
      new TransactionRunner() {
        @Override
        public <T> T execute(java.util.function.Supplier<T> work) {
          return work.get();
        }
      };

  @Test
  void aud15PaidCancelBeforeLastSellableEmitsEligibleForResaleTrueAndAfterEmitsFalse()
      throws Exception {
    UUID bookingId = UUID.randomUUID();
    UUID resId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();

    Booking beforeCutoff =
        cancellationPendingPaidBooking(
            bookingId, resId, custId, perfId, NOW.plusSeconds(3600), NOW.plusSeconds(7200));

    BookingRepository repo = mock(BookingRepository.class);
    BookingMessagingPort messaging = mock(BookingMessagingPort.class);
    when(repo.findByIdForUpdate(bookingId)).thenReturn(Optional.of(beforeCutoff));
    when(repo.save(any(Booking.class))).thenAnswer(inv -> inv.getArgument(0));
    when(repo.findCancellationIntent(bookingId))
        .thenReturn(
            Optional.of(
                new CancellationIntent(
                    UUID.randomUUID(),
                    bookingId,
                    CancellationIntentType.PAID_CUSTOMER_CANCELLATION,
                    NOW,
                    "USER_CANCEL",
                    true)));
    when(messaging.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);

    HandleEntitlementResultHandler handler =
        new HandleEntitlementResultHandler(
            repo, messaging, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    handler.handle(
        new HandleEntitlementResultCommand(
            bookingId, UUID.randomUUID(), UUID.randomUUID(), "BLOCKED", null, "USER_CANCEL"));

    ArgumentCaptor<String> eventTypes = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> payloads = ArgumentCaptor.forClass(String.class);
    verify(messaging, times(3))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            eventTypes.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            payloads.capture(),
            any());

    int restoreIdx = eventTypes.getAllValues().indexOf("RestoreOrRetireInventory");
    assertTrue(restoreIdx >= 0, "RestoreOrRetireInventory must be emitted");
    JsonNode restoreJson = MAPPER.readTree(payloads.getAllValues().get(restoreIdx));
    assertTrue(restoreJson.hasNonNull("eligibleForResale"));
    assertTrue(restoreJson.get("eligibleForResale").asBoolean());

    // After lastSellableAt: eligibleForResale MUST be explicitly false.
    Booking afterCutoff =
        cancellationPendingPaidBooking(
            bookingId, resId, custId, perfId, NOW.minusSeconds(60), NOW.plusSeconds(7200));
    BookingRepository repo2 = mock(BookingRepository.class);
    BookingMessagingPort messaging2 = mock(BookingMessagingPort.class);
    when(repo2.findByIdForUpdate(bookingId)).thenReturn(Optional.of(afterCutoff));
    when(repo2.save(any(Booking.class))).thenAnswer(inv -> inv.getArgument(0));
    when(repo2.findCancellationIntent(bookingId))
        .thenReturn(
            Optional.of(
                new CancellationIntent(
                    UUID.randomUUID(),
                    bookingId,
                    CancellationIntentType.PAID_CUSTOMER_CANCELLATION,
                    NOW,
                    "USER_CANCEL",
                    true)));
    when(messaging2.recordInboxOnce(any(), anyString(), any(), anyString(), any()))
        .thenReturn(true);

    new HandleEntitlementResultHandler(repo2, messaging2, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK)
        .handle(
            new HandleEntitlementResultCommand(
                bookingId, UUID.randomUUID(), UUID.randomUUID(), "BLOCKED", null, "USER_CANCEL"));

    ArgumentCaptor<String> types2 = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> payloads2 = ArgumentCaptor.forClass(String.class);
    verify(messaging2, times(3))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            types2.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            payloads2.capture(),
            any());
    int restoreIdx2 = types2.getAllValues().indexOf("RestoreOrRetireInventory");
    assertTrue(restoreIdx2 >= 0);
    JsonNode restoreJson2 = MAPPER.readTree(payloads2.getAllValues().get(restoreIdx2));
    assertTrue(restoreJson2.hasNonNull("eligibleForResale"));
    assertFalse(restoreJson2.get("eligibleForResale").asBoolean());
  }

  @Test
  void aud15HonoredWithdrawalEmitsFinalizeReservationGuardAndReleaseEmitsExplicitStillSellable()
      throws Exception {
    UUID bookingId = UUID.randomUUID();
    UUID resId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();

    Booking awaiting =
        Booking.materializeWithLines(
            bookingId,
            resId,
            custId,
            UUID.randomUUID(),
            perfId,
            UUID.randomUUID(),
            List.of(new BookingLine(0, UUID.randomUUID(), UUID.randomUUID(), 1, 5000L, "USD")),
            NOW.plusSeconds(600),
            true,
            NOW.plusSeconds(1800),
            NOW.plusSeconds(7200),
            NOW.plusSeconds(3600),
            NOW);
    CancellationIntent withdrawal =
        new CancellationIntent(
            UUID.randomUUID(),
            bookingId,
            CancellationIntentType.UNPAID_WITHDRAWAL,
            NOW,
            "USER_WITHDRAW",
            true);

    BookingRepository repo = mock(BookingRepository.class);
    BookingMessagingPort messaging = mock(BookingMessagingPort.class);
    when(repo.findByIdForUpdate(bookingId)).thenReturn(Optional.of(awaiting));
    when(repo.findCancellationIntent(bookingId)).thenReturn(Optional.of(withdrawal));
    when(repo.save(any(Booking.class))).thenAnswer(inv -> inv.getArgument(0));
    when(messaging.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);

    ApplyPaymentOutcomeHandler handler =
        new ApplyPaymentOutcomeHandler(repo, messaging, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    handler.handle(
        new ApplyPaymentOutcomeCommand(
            bookingId, UUID.randomUUID(), UUID.randomUUID(), "COLLECTED", null, "PAID"));

    ArgumentCaptor<String> types = ArgumentCaptor.forClass(String.class);
    verify(messaging, times(4))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            types.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            anyString(),
            any());
    assertTrue(types.getAllValues().contains("CommitReservation"));
    assertTrue(types.getAllValues().contains("FinalizeReservationGuard"));
    assertTrue(types.getAllValues().contains("BlockBookingEntitlement"));
    assertTrue(types.getAllValues().contains("BookingCancellationPending"));
    assertFalse(types.getAllValues().contains("RequestFullRefund"));

    // Unpaid safe-release MUST include explicit stillSellable boolean
    Booking unpaid =
        Booking.materializeWithLines(
            bookingId,
            resId,
            custId,
            UUID.randomUUID(),
            perfId,
            UUID.randomUUID(),
            List.of(new BookingLine(0, UUID.randomUUID(), UUID.randomUUID(), 1, 5000L, "USD")),
            NOW.plusSeconds(600),
            true,
            NOW.plusSeconds(1800),
            NOW.plusSeconds(7200),
            NOW.plusSeconds(3600),
            NOW);
    BookingRepository repo2 = mock(BookingRepository.class);
    BookingMessagingPort messaging2 = mock(BookingMessagingPort.class);
    when(repo2.findByIdForUpdate(bookingId)).thenReturn(Optional.of(unpaid));
    when(repo2.save(any(Booking.class))).thenAnswer(inv -> inv.getArgument(0));
    when(messaging2.recordInboxOnce(any(), anyString(), any(), anyString(), any()))
        .thenReturn(true);
    new ApplyPaymentOutcomeHandler(repo2, messaging2, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK)
        .handle(
            new ApplyPaymentOutcomeCommand(
                bookingId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "RELEASE_AUTHORIZED",
                UUID.randomUUID(),
                "EXPIRED"));

    ArgumentCaptor<String> types2 = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> payloads2 = ArgumentCaptor.forClass(String.class);
    verify(messaging2, times(2))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            types2.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            payloads2.capture(),
            any());
    int relIdx = types2.getAllValues().indexOf("ReleaseReservation");
    assertTrue(relIdx >= 0);
    JsonNode relJson = MAPPER.readTree(payloads2.getAllValues().get(relIdx));
    assertTrue(relJson.hasNonNull("stillSellable"));
    assertTrue(relJson.get("stillSellable").asBoolean());
  }

  @Test
  void aud15Cv10SweeperRequestsOnlyBlockBookingEntitlementAndEntersCancellationPending() {
    UUID bookingId = UUID.randomUUID();
    Booking confirmedUnfulfilled =
        Booking.reconstitute(
            bookingId,
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            1,
            5000L,
            5000L,
            "USD",
            List.of(new BookingLine(0, UUID.randomUUID(), UUID.randomUUID(), 1, 5000L, "USD")),
            BookingStatus.CONFIRMED,
            PaymentStatus.COLLECTED,
            FulfillmentStatus.ISSUANCE_REQUESTED,
            NOW.minusSeconds(600),
            true,
            NOW.minusSeconds(300),
            NOW.minusSeconds(10),
            NOW.minusSeconds(120),
            UUID.randomUUID(),
            null,
            null,
            1L,
            NOW.minusSeconds(900),
            NOW.minusSeconds(300));

    BookingRepository repo = mock(BookingRepository.class);
    BookingMessagingPort messaging = mock(BookingMessagingPort.class);
    when(repo.findUnavailableAtCheckInCloseBookings(NOW, 50))
        .thenReturn(List.of(confirmedUnfulfilled));
    when(repo.findByIdForUpdate(bookingId)).thenReturn(Optional.of(confirmedUnfulfilled));
    when(repo.findCancellationIntent(bookingId)).thenReturn(Optional.empty());
    AtomicReference<Booking> savedRef = new AtomicReference<>();
    when(repo.save(any(Booking.class)))
        .thenAnswer(
            inv -> {
              savedRef.set(inv.getArgument(0));
              return inv.getArgument(0);
            });

    SweepCheckInCloseExceptionsHandler sweeper =
        new SweepCheckInCloseExceptionsHandler(
            repo, messaging, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    var res = sweeper.handle(new SweepCheckInCloseExceptionsCommand(50));

    assertEquals(1, res.refundedCount());
    assertEquals(BookingStatus.CANCELLATION_PENDING, savedRef.get().bookingStatus());
    ArgumentCaptor<String> types = ArgumentCaptor.forClass(String.class);
    verify(messaging, times(2))
        .enqueueOutbox(
            any(),
            anyString(),
            any(),
            anyLong(),
            types.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            anyString(),
            any());
    assertTrue(types.getAllValues().contains("BlockBookingEntitlement"));
    assertFalse(types.getAllValues().contains("RequestFullRefund"));
    assertFalse(types.getAllValues().contains("RestoreOrRetireInventory"));
  }

  @Test
  void aud16CancellationRejectedRevertsCancellationPendingToConfirmedAndClearsIntent() {
    UUID bookingId = UUID.randomUUID();
    Booking pendingCancel =
        cancellationPendingPaidBooking(
            bookingId,
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            NOW.plusSeconds(3600),
            NOW.plusSeconds(7200));
    assertEquals(BookingStatus.CANCELLATION_PENDING, pendingCancel.bookingStatus());

    BookingRepository repo = mock(BookingRepository.class);
    BookingMessagingPort messaging = mock(BookingMessagingPort.class);
    when(repo.findByIdForUpdate(bookingId)).thenReturn(Optional.of(pendingCancel));
    when(repo.findCancellationIntent(bookingId))
        .thenReturn(
            Optional.of(
                new CancellationIntent(
                    UUID.randomUUID(),
                    bookingId,
                    CancellationIntentType.PAID_CUSTOMER_CANCELLATION,
                    NOW,
                    "USER_CANCEL",
                    true)));
    when(repo.save(any(Booking.class))).thenAnswer(inv -> inv.getArgument(0));
    when(messaging.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);

    HandleEntitlementResultHandler handler =
        new HandleEntitlementResultHandler(
            repo, messaging, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    var res =
        handler.handle(
            new HandleEntitlementResultCommand(
                bookingId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                "CANCELLATION_REJECTED",
                null,
                "TICKET_ALREADY_USED"));

    assertEquals("CONFIRMED", res.bookingStatus());
    assertEquals(BookingStatus.CONFIRMED, pendingCancel.bookingStatus());
    verify(repo, times(1)).deleteCancellationIntent(bookingId);
  }

  @Test
  @SuppressWarnings("unchecked")
  void aud16And21MaterializeFailsClosedWithoutCatalogTermsAndUpdateDeadlinesEmitsRescheduleAck()
      throws Exception {
    SqsClient sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenAnswer(
            inv ->
                GetQueueUrlResponse.builder()
                    .queueUrl("http://sqs/" + ((GetQueueUrlRequest) inv.getArgument(0)).queueName())
                    .build());

    UUID perfId = UUID.randomUUID();
    Instant newLastSellable = NOW.plusSeconds(5400);
    Instant newCheckInClose = NOW.plusSeconds(9000);
    Instant newCancelDeadline = NOW.plusSeconds(3600);

    Message updateDeadlinesMsg =
        Message.builder()
            .messageId("m-resched")
            .receiptHandle("rh-resched")
            .attributes(
                Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "performance:" + perfId))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"UpdatePerformanceDeadlines\",\"payload\":{\"performanceId\":\""
                    + perfId
                    + "\",\"lastSellableAt\":\""
                    + newLastSellable
                    + "\",\"checkInClosesAt\":\""
                    + newCheckInClose
                    + "\",\"cancellationEnabled\":true,\"cancellationDeadline\":\""
                    + newCancelDeadline
                    + "\"}}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(updateDeadlinesMsg)).build());

    BookingRepository bookingRepo = mock(BookingRepository.class);
    BookingMessagingPort messagingPort = mock(BookingMessagingPort.class);
    when(messagingPort.recordInboxOnce(any(), anyString(), any(), anyString(), any()))
        .thenReturn(true);
    when(bookingRepo.updateActivePerformanceDeadlines(any(), any(), any(), any(), any(), any()))
        .thenReturn(3);
    var barrierRepo = mock(SpringDataBookingInboxGroupBarrierRepository.class);
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);

    BookingMessagingRuntimeWorker worker =
        new BookingMessagingRuntimeWorker(
            true,
            false,
            "booking-test-1",
            mock(SpringDataBookingOutboxRepository.class),
            mock(SpringDataBookingOutboxGroupCursorRepository.class),
            mock(SpringDataBookingKafkaOutboxRepository.class),
            mock(SpringDataBookingKafkaOutboxCursorRepository.class),
            barrierRepo,
            mock(SpringDataBookingInboxRetryStateRepository.class),
            mock(SpringDataBookingInboxDeadLetterRepository.class),
            mock(SpringDataBookingSchedulerLeaseRepository.class),
            DIRECT_TX,
            mock(MaterializeBookingHandler.class),
            mock(ApplyPaymentOutcomeHandler.class),
            mock(HandleEntitlementResultHandler.class),
            mock(HandleOrganizerCancellationHandler.class),
            mock(HandleRefundSettledHandler.class),
            mock(SweepExpiredCheckoutsHandler.class),
            mock(SweepCheckInCloseExceptionsHandler.class),
            bookingRepo,
            messagingPort,
            sqs,
            mock(KafkaTemplate.class),
            MAPPER,
            FIXED_CLOCK,
            "booking-commands.fifo",
            "catalog-replies.fifo",
            "ticketing.booking.events.v1",
            "http://127.0.0.1:1");

    worker.pollQueue("booking-commands.fifo");

    verify(bookingRepo, times(1))
        .updateActivePerformanceDeadlines(
            perfId, newLastSellable, newCheckInClose, Boolean.TRUE, newCancelDeadline, NOW);
    ArgumentCaptor<SendMessageRequest> ackReqCaptor =
        ArgumentCaptor.forClass(SendMessageRequest.class);
    verify(sqs, times(1)).sendMessage(ackReqCaptor.capture());
    assertTrue(ackReqCaptor.getValue().queueUrl().endsWith("catalog-replies.fifo"));
    JsonNode ackBody = MAPPER.readTree(ackReqCaptor.getValue().messageBody());
    assertEquals("RescheduleBarrierAck", ackBody.get("replyType").asText());
    assertEquals("BOOKING", ackBody.get("participant").asText());
    assertEquals(perfId.toString(), ackBody.get("aggregateId").asText());

    // Fail-closed MaterializeBooking when catalog terms are unreachable and omitted from payload
    Message missingTermsMsg =
        Message.builder()
            .messageId("m-mat")
            .receiptHandle("rh-mat")
            .attributes(
                Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + UUID.randomUUID()))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"MaterializeBooking\",\"payload\":{\"reservationId\":\""
                    + UUID.randomUUID()
                    + "\",\"customerId\":\""
                    + UUID.randomUUID()
                    + "\",\"performanceId\":\""
                    + perfId
                    + "\",\"campaignId\":\""
                    + UUID.randomUUID()
                    + "\",\"offerId\":\""
                    + UUID.randomUUID()
                    + "\",\"categoryId\":\""
                    + UUID.randomUUID()
                    + "\",\"quantity\":1,\"unitPriceMinor\":5000,\"currency\":\"USD\",\"checkoutDeadline\":\""
                    + NOW.plusSeconds(600)
                    + "\"}}")
            .build();
    MaterializeBookingHandler matHandler = mock(MaterializeBookingHandler.class);
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(missingTermsMsg)).build());
    var retryRepo = mock(SpringDataBookingInboxRetryStateRepository.class);
    when(retryRepo.incrementAttempt(any(), anyString(), anyString(), any())).thenReturn(1);
    BookingMessagingRuntimeWorker worker2 =
        new BookingMessagingRuntimeWorker(
            true,
            false,
            "booking-test-2",
            mock(SpringDataBookingOutboxRepository.class),
            mock(SpringDataBookingOutboxGroupCursorRepository.class),
            mock(SpringDataBookingKafkaOutboxRepository.class),
            mock(SpringDataBookingKafkaOutboxCursorRepository.class),
            barrierRepo,
            retryRepo,
            mock(SpringDataBookingInboxDeadLetterRepository.class),
            mock(SpringDataBookingSchedulerLeaseRepository.class),
            DIRECT_TX,
            matHandler,
            mock(ApplyPaymentOutcomeHandler.class),
            mock(HandleEntitlementResultHandler.class),
            mock(HandleOrganizerCancellationHandler.class),
            mock(HandleRefundSettledHandler.class),
            mock(SweepExpiredCheckoutsHandler.class),
            mock(SweepCheckInCloseExceptionsHandler.class),
            bookingRepo,
            messagingPort,
            sqs,
            mock(KafkaTemplate.class),
            MAPPER,
            FIXED_CLOCK,
            "booking-commands.fifo",
            "catalog-replies.fifo",
            "ticketing.booking.events.v1",
            "http://127.0.0.1:1");
    worker2.pollQueue("booking-commands.fifo");
    verify(matHandler, never()).handle(any());
    verify(retryRepo, times(1)).incrementAttempt(any(), anyString(), anyString(), any());
  }

  private static Booking cancellationPendingPaidBooking(
      UUID bookingId,
      UUID resId,
      UUID custId,
      UUID perfId,
      Instant lastSellableAt,
      Instant checkInClosesAt) {
    return Booking.reconstitute(
        bookingId,
        resId,
        custId,
        UUID.randomUUID(),
        perfId,
        UUID.randomUUID(),
        UUID.randomUUID(),
        UUID.randomUUID(),
        1,
        5000L,
        5000L,
        "USD",
        List.of(new BookingLine(0, UUID.randomUUID(), UUID.randomUUID(), 1, 5000L, "USD")),
        BookingStatus.CANCELLATION_PENDING,
        PaymentStatus.COLLECTED,
        FulfillmentStatus.AVAILABLE,
        NOW.minusSeconds(600),
        true,
        NOW.plusSeconds(1800),
        checkInClosesAt,
        lastSellableAt,
        UUID.randomUUID(),
        null,
        NOW.minusSeconds(300),
        1L,
        NOW.minusSeconds(900),
        NOW.minusSeconds(300));
  }
}
