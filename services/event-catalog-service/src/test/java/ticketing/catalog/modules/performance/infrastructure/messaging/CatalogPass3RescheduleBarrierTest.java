package ticketing.catalog.modules.performance.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack.RecordRescheduleBarrierAckCommand;
import ticketing.catalog.modules.performance.application.commands.recordreschedulebarrierack.RecordRescheduleBarrierAckHandler;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceCommand;
import ticketing.catalog.modules.performance.application.commands.rescheduleperformance.ReschedulePerformanceHandler;
import ticketing.catalog.modules.performance.application.ports.outbound.CatalogReferenceReader;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceIdGenerator;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceLifecyclePort;
import ticketing.catalog.modules.performance.application.ports.outbound.PerformanceRepository;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceStatus;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

final class CatalogPass3RescheduleBarrierTest {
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
  void aud21RescheduleFansOutFullPolicyToThreeServicesAndCompletesThreeParticipantBarrier()
      throws Exception {
    UUID perfId = UUID.randomUUID();
    UUID eventId = UUID.randomUUID();
    UUID venueId = UUID.randomUUID();
    Performance published =
        Performance.reconstitute(
            new PerformanceId(perfId),
            new CatalogEventId(eventId),
            new CatalogVenueId(venueId),
            new PerformanceWindow(NOW.plusSeconds(86400), NOW.plusSeconds(93600)),
            new PerformancePolicy(
                NOW.plusSeconds(82800),
                NOW.plusSeconds(79200),
                NOW.plusSeconds(88200),
                true,
                NOW.plusSeconds(43200)),
            PerformanceStatus.PUBLISHED,
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(1800),
            List.of());

    PerformanceRepository repo = mock(PerformanceRepository.class);
    CatalogReferenceReader refReader = mock(CatalogReferenceReader.class);
    PerformanceLifecyclePort lifecycle = mock(PerformanceLifecyclePort.class);
    PerformanceIdGenerator idGen = mock(PerformanceIdGenerator.class);
    when(idGen.nextMessageId()).thenAnswer(inv -> UUID.randomUUID());
    when(repo.findById(new PerformanceId(perfId))).thenReturn(Optional.of(published));
    when(repo.findByIdForUpdate(new PerformanceId(perfId))).thenReturn(Optional.of(published));
    when(repo.save(any())).thenAnswer(inv -> inv.getArgument(0));
    when(refReader.venueExists(any())).thenReturn(true);

    Instant newStarts = NOW.plusSeconds(172800);
    Instant newEnds = NOW.plusSeconds(180000);
    Instant newLastSellable = NOW.plusSeconds(169200);
    Instant newCheckInOpens = NOW.plusSeconds(165600);
    Instant newCheckInCloses = NOW.plusSeconds(174600);
    Instant newCancelDeadline = NOW.plusSeconds(129600);

    ReschedulePerformanceHandler reschedHandler =
        new ReschedulePerformanceHandler(repo, refReader, lifecycle, idGen, DIRECT_TX, FIXED_CLOCK);
    reschedHandler.handle(
        new ReschedulePerformanceCommand(
            perfId,
            venueId,
            newStarts,
            newEnds,
            newLastSellable,
            newCheckInOpens,
            newCheckInCloses,
            true,
            newCancelDeadline,
            UUID.randomUUID()));

    ArgumentCaptor<String> eventTypes = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> payloads = ArgumentCaptor.forClass(String.class);
    verify(lifecycle, times(4))
        .enqueueOutbox(
            any(),
            eq("Performance"),
            eq(perfId),
            anyLong(),
            eventTypes.capture(),
            anyString(),
            anyString(),
            anyString(),
            any(),
            any(),
            payloads.capture(),
            eq(NOW));
    assertTrue(eventTypes.getAllValues().contains("PreparePerformancePolicyRevision"));
    assertTrue(eventTypes.getAllValues().contains("UpdatePerformanceGateWindow"));
    assertTrue(eventTypes.getAllValues().contains("UpdatePerformanceDeadlines"));
    assertTrue(eventTypes.getAllValues().contains("PerformanceRescheduled"));

    int bookingIdx = eventTypes.getAllValues().indexOf("UpdatePerformanceDeadlines");
    JsonNode bookingPayload = MAPPER.readTree(payloads.getAllValues().get(bookingIdx));
    assertEquals(newLastSellable.toString(), bookingPayload.get("lastSellableAt").asText());
    assertEquals(newCheckInCloses.toString(), bookingPayload.get("checkInClosesAt").asText());
    assertEquals(newCancelDeadline.toString(), bookingPayload.get("cancellationDeadline").asText());

    // 3-participant RESCHEDULE barrier completes ONLY when INVENTORY, TICKETING, BOOKING all ACK.
    Set<String> acked = new HashSet<>();
    when(lifecycle.recordInboxOnce(any(), anyString(), any(), anyString(), any())).thenReturn(true);
    when(lifecycle.findAcknowledgedParticipants(perfId, "RESCHEDULE"))
        .thenAnswer(inv -> Set.copyOf(acked));
    org.mockito.Mockito.doAnswer(
            inv -> {
              acked.add(inv.getArgument(2));
              return null;
            })
        .when(lifecycle)
        .recordBarrierAck(eq(perfId), eq("RESCHEDULE"), anyString(), any(), anyInt(), any());

    RecordRescheduleBarrierAckHandler ackHandler =
        new RecordRescheduleBarrierAckHandler(repo, lifecycle, idGen, DIRECT_TX, FIXED_CLOCK);
    var ack1 =
        ackHandler.handle(
            new RecordRescheduleBarrierAckCommand(
                perfId, "INVENTORY", UUID.randomUUID(), UUID.randomUUID()));
    assertFalse(ack1.barrierComplete());
    var ack2 =
        ackHandler.handle(
            new RecordRescheduleBarrierAckCommand(
                perfId, "TICKETING", UUID.randomUUID(), UUID.randomUUID()));
    assertFalse(ack2.barrierComplete());
    var ack3 =
        ackHandler.handle(
            new RecordRescheduleBarrierAckCommand(
                perfId, "BOOKING", UUID.randomUUID(), UUID.randomUUID()));
    assertTrue(ack3.barrierComplete());
    assertEquals(Set.of("INVENTORY", "TICKETING", "BOOKING"), ack3.acknowledgedParticipants());
  }
}
