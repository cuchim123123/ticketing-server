package ticketing.ticketing.modules.ticket.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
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
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.modules.ticket.infrastructure.observability.MicrometerTicketingMetricsAdapter;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxDeadLetterRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxGroupBarrierRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRetryStateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxGroupCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingSchedulerLeaseRepository;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

final class TicketingPass1MessagingAndInboxTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC);

  @Test
  @SuppressWarnings("unchecked")
  void failsClosedOnUnknownCommandAndShortCircuitsSameGroupTailWithVisibilityReset() {
    var outboxRepo = mock(SpringDataTicketingOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataTicketingOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataTicketingKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataTicketingKafkaOutboxCursorRepository.class);
    var barrierRepo = mock(SpringDataTicketingInboxGroupBarrierRepository.class);
    var retryRepo = mock(SpringDataTicketingInboxRetryStateRepository.class);
    var deadLetterRepo = mock(SpringDataTicketingInboxDeadLetterRepository.class);
    var leaseRepo = mock(SpringDataTicketingSchedulerLeaseRepository.class);
    var ticketingRepo = mock(TicketingRepository.class);
    var regHandler = mock(RegisterPerformanceGateHandler.class);
    var issueHandler = mock(IssueTicketsHandler.class);
    var blockHandler = mock(BlockBookingEntitlementHandler.class);
    var closeHandler = mock(ClosePerformanceGateHandler.class);
    var sqs = mock(SqsClient.class);
    var kafka = mock(KafkaTemplate.class);

    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/ticketing-commands.fifo").build());
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);
    when(retryRepo.incrementAttempt(any(), anyString(), anyString(), any())).thenReturn(1);

    UUID bookingA = UUID.randomUUID();
    UUID bookingB = UUID.randomUUID();
    UUID bookingC = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    // Group A: transient failure on msg1 -> msg2 in Group A MUST NOT execute & MUST reset
    // visibility!
    Message mA1 =
        Message.builder()
            .messageId("mA1")
            .receiptHandle("rhA1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingA))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"IssueTickets\",\"payload\":{\"bookingId\":\""
                    + bookingA
                    + "\",\"performanceId\":\""
                    + perfId
                    + "\",\"customerId\":\""
                    + customerId
                    + "\",\"categoryId\":\""
                    + catId
                    + "\",\"quantity\":1}}")
            .build();
    Message mA2 =
        Message.builder()
            .messageId("mA2")
            .receiptHandle("rhA2")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingA))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"BlockBookingEntitlement\",\"payload\":{\"bookingId\":\""
                    + bookingA
                    + "\",\"performanceId\":\""
                    + perfId
                    + "\",\"customerId\":\""
                    + customerId
                    + "\",\"cancellationType\":\"ORDINARY\"}}")
            .build();
    // Group B: unknown command -> MUST fail closed and quarantine group B!
    Message mB1 =
        Message.builder()
            .messageId("mB1")
            .receiptHandle("rhB1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingB))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"UnknownContractCmd\",\"payload\":{}}")
            .build();
    // Group C (same concert, distinct booking group!): MUST succeed without HoL blocking!
    Message mC1 =
        Message.builder()
            .messageId("mC1")
            .receiptHandle("rhC1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingC))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"IssueTickets\",\"payload\":{\"bookingId\":\""
                    + bookingC
                    + "\",\"performanceId\":\""
                    + perfId
                    + "\",\"customerId\":\""
                    + customerId
                    + "\",\"categoryId\":\""
                    + catId
                    + "\",\"quantity\":1}}")
            .build();

    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(mA1, mA2, mB1, mC1)).build());
    when(issueHandler.handle(any(IssueTicketsCommand.class)))
        .thenAnswer(
            inv -> {
              IssueTicketsCommand cmd = inv.getArgument(0);
              if (bookingA.equals(cmd.bookingId())) {
                throw new IllegalStateException("Transient DB pool exhaustion");
              }
              return null;
            });

    TransactionRunner tx = new ImmediateTxRunner();
    TicketingMessagingRuntimeWorker worker =
        new TicketingMessagingRuntimeWorker(
            false,
            false,
            outboxRepo,
            sqsCursorRepo,
            kafkaOutboxRepo,
            kafkaCursorRepo,
            barrierRepo,
            retryRepo,
            deadLetterRepo,
            leaseRepo,
            ticketingRepo,
            tx,
            regHandler,
            issueHandler,
            blockHandler,
            closeHandler,
            sqs,
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "ticketing-commands.fifo",
            "catalog-replies.fifo",
            "ticketing.entitlement.events.v1");

    worker.pollCommands();

    // AUD-03: worker MUST NOT call standalone recordInboxOnce before handler dispatch!
    verify(ticketingRepo, never()).recordInboxOnce(any(), anyString(), any(), anyString(), any());
    // AUD-02: mA2 in failed group A skipped + visibility reset to 0!
    verify(blockHandler, never()).handle(any());
    verify(sqs, times(1))
        .changeMessageVisibility(
            ChangeMessageVisibilityRequest.builder()
                .queueUrl("http://sqs/ticketing-commands.fifo")
                .receiptHandle("rhA2")
                .visibilityTimeout(0)
                .build());
    // AUD-02: unknown command in group B quarantined (fail-closed)
    verify(barrierRepo, times(1))
        .quarantineGroup(
            eq("booking:" + bookingB), any(), eq("UnknownContractCmd"), anyString(), any());
    // AUD-05: independent booking group C succeeded cleanly without concert-wide stall
    verify(sqs, times(1))
        .deleteMessage(
            DeleteMessageRequest.builder()
                .queueUrl("http://sqs/ticketing-commands.fifo")
                .receiptHandle("rhC1")
                .build());
  }

  @Test
  void recordsInboxAtomicallyOnlyOnTerminalCommitAndIncrementsRealMetrics() {
    TicketingRepository repo = mock(TicketingRepository.class);
    QrCredentialSignerPort signer = mock(QrCredentialSignerPort.class);
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    var metrics = new MicrometerTicketingMetricsAdapter(meterRegistry);
    TicketingIdGenerator idGen = UUID::randomUUID;

    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();
    UUID msgId = UUID.randomUUID();
    UUID opId = UUID.randomUUID();

    Instant now = FIXED_CLOCK.instant();
    PerformanceGate openGate =
        new PerformanceGate(
            perfId,
            GateStatus.OPEN,
            now.minusSeconds(300),
            now.plusSeconds(3600),
            true,
            now.plusSeconds(1800),
            1L,
            now);
    when(repo.findGate(perfId)).thenReturn(Optional.of(openGate));
    when(repo.findGateForUpdate(perfId)).thenReturn(Optional.of(openGate));
    when(repo.findGateForShare(perfId)).thenReturn(Optional.of(openGate));
    when(signer.signCredential(any(), any(), any(), any(), anyInt()))
        .thenReturn(new SignedQrCredential("kid-1", "a.b.c"));

    // First attempt crashes during saveEntitlement (simulating crash before terminal commit)
    AtomicInteger attempt = new AtomicInteger(0);
    BookingEntitlement created =
        BookingEntitlement.createIssued(bookingId, perfId, customerId, 1, now);
    when(repo.findEntitlement(bookingId)).thenReturn(Optional.empty());
    when(repo.findEntitlementForUpdate(bookingId))
        .thenAnswer(inv -> attempt.get() <= 1 ? Optional.empty() : Optional.of(created));
    when(repo.saveEntitlement(any()))
        .thenAnswer(
            inv -> {
              if (attempt.incrementAndGet() == 1) {
                throw new IllegalStateException("Simulated crash in Tx2");
              }
              return inv.getArgument(0);
            });
    Ticket ticket =
        new Ticket(
            UUID.randomUUID(),
            bookingId,
            perfId,
            catId,
            customerId,
            0,
            1,
            ticketing.ticketing.modules.ticket.domain.valueobjects.TicketStatus.UNUSED,
            1,
            "kid-1",
            "a.b.c",
            now,
            now);
    when(repo.findTicketsByBooking(bookingId)).thenReturn(List.of(ticket));
    when(repo.saveAllTickets(any())).thenReturn(List.of(ticket));
    when(signer.verifyCredential("a.b.c"))
        .thenReturn(
            Optional.of(
                new VerifiedQrCredential(ticket.id(), bookingId, perfId, catId, 1, "kid-1")));

    IssueTicketsHandler handler =
        new IssueTicketsHandler(repo, signer, idGen, new ImmediateTxRunner(), FIXED_CLOCK, metrics);

    // Attempt 1 fails -> inbox MUST NOT have been burned!
    assertThrows(
        IllegalStateException.class,
        () ->
            handler.handle(
                new IssueTicketsCommand(bookingId, perfId, catId, customerId, 1, msgId, opId)));
    verify(repo, never()).recordInboxOnce(any(), anyString(), any(), anyString(), any());

    // Attempt 2 (SQS redelivery) succeeds -> inbox recorded atomically & real counter incremented!
    var result =
        handler.handle(
            new IssueTicketsCommand(bookingId, perfId, catId, customerId, 1, msgId, opId));
    assertEquals("AVAILABLE", result.availabilityStatus());
    verify(repo, times(1))
        .recordInboxOnce(eq(msgId), eq("booking-service"), eq(opId), eq("IssueTickets"), any());
    assertEquals(1.0, meterRegistry.counter("ticketing_credentials_verified_available").count());

    // Past check-in close K increments ticketing_issuance_past_cutoff!
    UUID pastPerf = UUID.randomUUID();
    PerformanceGate pastGate =
        new PerformanceGate(
            pastPerf,
            GateStatus.OPEN,
            now.minusSeconds(7200),
            now.minusSeconds(60),
            false,
            null,
            1L,
            now);
    when(repo.findGate(pastPerf)).thenReturn(Optional.of(pastGate));
    assertThrows(
        TicketingDomainException.class,
        () ->
            handler.handle(
                new IssueTicketsCommand(
                    UUID.randomUUID(), pastPerf, catId, customerId, 1, UUID.randomUUID(), opId)));
    assertEquals(1.0, meterRegistry.counter("ticketing_issuance_past_cutoff").count());
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }
  }
}
