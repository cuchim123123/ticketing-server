package ticketing.ticketing.modules.ticket.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsCommand;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateCommand;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.models.SignedQrCredential;
import ticketing.ticketing.modules.ticket.application.models.VerifiedQrCredential;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.domain.aggregates.BookingEntitlement;
import ticketing.ticketing.modules.ticket.domain.aggregates.PerformanceGate;
import ticketing.ticketing.modules.ticket.domain.entities.Ticket;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.GateStatus;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxDeadLetterRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxGroupBarrierRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRetryStateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingKafkaOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxGroupCursorRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingSchedulerLeaseRepository;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

final class TicketingPass3ConcurrencyAndRejectionTest {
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
  void aud19IssueTicketsAcquiresSharedGateLockNotExclusiveUpdateLock() {
    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();
    UUID catId = UUID.randomUUID();

    PerformanceGate openGate =
        new PerformanceGate(
            perfId,
            GateStatus.OPEN,
            NOW.minusSeconds(60),
            NOW.plusSeconds(3600),
            true,
            NOW.plusSeconds(1800),
            1L,
            NOW);
    BookingEntitlement created = BookingEntitlement.createIssued(bookingId, perfId, custId, 1, NOW);

    TicketingRepository repo = mock(TicketingRepository.class);
    when(repo.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);
    when(repo.findGate(perfId)).thenReturn(Optional.of(openGate));
    when(repo.findGateForShare(perfId)).thenReturn(Optional.of(openGate));
    when(repo.findEntitlement(bookingId)).thenReturn(Optional.empty());
    when(repo.findEntitlementForUpdate(bookingId))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(created));
    when(repo.saveEntitlement(any())).thenAnswer(inv -> inv.getArgument(0));
    AtomicReference<List<Ticket>> savedTickets = new AtomicReference<>(List.of());
    when(repo.findTicketsByBooking(bookingId)).thenAnswer(inv -> savedTickets.get());
    when(repo.saveAllTickets(any()))
        .thenAnswer(
            inv -> {
              @SuppressWarnings("unchecked")
              List<Ticket> list = (List<Ticket>) inv.getArgument(0);
              savedTickets.set(list);
              return list;
            });

    QrCredentialSignerPort signer = mock(QrCredentialSignerPort.class);
    AtomicReference<UUID> signedTicketId = new AtomicReference<>();
    when(signer.signCredential(any(), any(), any(), any(), org.mockito.ArgumentMatchers.anyInt()))
        .thenAnswer(
            inv -> {
              signedTicketId.set(inv.getArgument(0));
              return new SignedQrCredential("kid-1", "qr-token-1");
            });
    when(signer.verifyCredential("qr-token-1"))
        .thenAnswer(
            inv ->
                Optional.of(
                    new VerifiedQrCredential(
                        signedTicketId.get(), bookingId, perfId, catId, 1, "kid-1")));

    IssueTicketsHandler handler =
        new IssueTicketsHandler(repo, signer, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);
    var result =
        handler.handle(
            new IssueTicketsCommand(
                bookingId, perfId, custId, catId, 1, UUID.randomUUID(), UUID.randomUUID()));

    assertEquals("AVAILABLE", result.availabilityStatus());
    verify(repo, times(2)).findGateForShare(perfId);
    verify(repo, never()).findGateForUpdate(perfId);
  }

  @Test
  @SuppressWarnings("unchecked")
  void aud16And21OrdinaryBlockRejectionEmitsCancellationRejectedAndRescheduleEmitsAck()
      throws Exception {
    UUID bookingId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID custId = UUID.randomUUID();

    var sqs = mock(SqsClient.class);
    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/ticketing-commands.fifo").build());
    var barrierRepo = mock(SpringDataTicketingInboxGroupBarrierRepository.class);
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);
    var deadLetterRepo = mock(SpringDataTicketingInboxDeadLetterRepository.class);
    var ticketingRepo = mock(TicketingRepository.class);
    when(ticketingRepo.recordInboxOnce(any(), anyString(), any(), anyString(), any()))
        .thenReturn(true);

    var blockHandler = mock(BlockBookingEntitlementHandler.class);
    when(blockHandler.handle(any()))
        .thenThrow(
            new TicketingDomainException(
                "TICKET_ALREADY_USED", "Ticket was already scanned at gate"));

    Message blockMsg =
        Message.builder()
            .messageId("m-block")
            .receiptHandle("rh-block")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingId))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"BlockBookingEntitlement\",\"payload\":{\"bookingId\":\""
                    + bookingId
                    + "\",\"performanceId\":\""
                    + perfId
                    + "\",\"customerId\":\""
                    + custId
                    + "\",\"cancellationType\":\"ORDINARY\",\"reason\":\"USER_CANCEL\"}}")
            .build();
    Message reschedMsg =
        Message.builder()
            .messageId("m-resched")
            .receiptHandle("rh-resched")
            .attributes(
                Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "performance:" + perfId))
            .body(
                "{\"eventId\":\""
                    + UUID.randomUUID()
                    + "\",\"commandType\":\"UpdatePerformanceGateWindow\",\"payload\":{\"performanceId\":\""
                    + perfId
                    + "\",\"checkInOpensAt\":\""
                    + NOW.plusSeconds(3600)
                    + "\",\"checkInClosesAt\":\""
                    + NOW.plusSeconds(7200)
                    + "\",\"cancellationEnabled\":true,\"cancellationDeadline\":\""
                    + NOW.plusSeconds(1800)
                    + "\"}}")
            .build();

    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder().messages(List.of(blockMsg, reschedMsg)).build());

    TicketingMessagingRuntimeWorker worker =
        new TicketingMessagingRuntimeWorker(
            true,
            false,
            mock(SpringDataTicketingOutboxRepository.class),
            mock(SpringDataTicketingOutboxGroupCursorRepository.class),
            mock(SpringDataTicketingKafkaOutboxRepository.class),
            mock(SpringDataTicketingKafkaOutboxCursorRepository.class),
            barrierRepo,
            mock(SpringDataTicketingInboxRetryStateRepository.class),
            deadLetterRepo,
            mock(SpringDataTicketingSchedulerLeaseRepository.class),
            ticketingRepo,
            DIRECT_TX,
            mock(RegisterPerformanceGateHandler.class),
            mock(IssueTicketsHandler.class),
            blockHandler,
            mock(ClosePerformanceGateHandler.class),
            sqs,
            mock(KafkaTemplate.class),
            MAPPER,
            FIXED_CLOCK,
            "ticketing-commands.fifo",
            "catalog-replies.fifo",
            "ticketing.entitlement.events.v1");

    worker.pollCommands();

    verify(deadLetterRepo, never()).saveAndFlush(any());
    verify(sqs, times(2)).deleteMessage(any(DeleteMessageRequest.class));
    ArgumentCaptor<String> types = ArgumentCaptor.forClass(String.class);
    verify(ticketingRepo, times(2))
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
            anyString(),
            any());
    assertTrue(types.getAllValues().contains("BookingCancellationRejected"));

    ArgumentCaptor<SendMessageRequest> ackReqCaptor =
        ArgumentCaptor.forClass(SendMessageRequest.class);
    verify(sqs, times(1)).sendMessage(ackReqCaptor.capture());
    JsonNode ack = MAPPER.readTree(ackReqCaptor.getValue().messageBody());
    assertEquals("RescheduleBarrierAck", ack.get("replyType").asText());
    assertEquals("TICKETING", ack.get("participant").asText());
    assertEquals(perfId.toString(), ack.get("aggregateId").asText());

    // RegisterPerformanceGateHandler refuses to reopen a CLOSED gate during reschedule
    PerformanceGate closedGate =
        new PerformanceGate(
            perfId,
            GateStatus.CLOSED,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(60),
            true,
            NOW.minusSeconds(120),
            1L,
            NOW.minusSeconds(60));
    TicketingRepository closedRepo = mock(TicketingRepository.class);
    when(closedRepo.findGateForUpdate(perfId)).thenReturn(Optional.of(closedGate));
    RegisterPerformanceGateHandler regHandler =
        new RegisterPerformanceGateHandler(closedRepo, DIRECT_TX, FIXED_CLOCK);
    var gateRes =
        regHandler.handle(
            new RegisterPerformanceGateCommand(
                perfId, NOW.plusSeconds(3600), NOW.plusSeconds(7200), true, NOW.plusSeconds(1800)));
    assertEquals("CLOSED", gateRes.gateStatus());
    verify(closedRepo, never()).saveGate(any());
  }
}
