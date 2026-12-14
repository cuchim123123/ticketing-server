package ticketing.admission.modules.waitingroom.infrastructure.workers;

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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import ticketing.admission.configuration.IdentityRevocationTracker;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantCommand;
import ticketing.admission.modules.waitingroom.application.commands.bindgrant.BindGrantHandler;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueCommand;
import ticketing.admission.modules.waitingroom.application.commands.joinqueue.JoinQueueHandler;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.exceptions.DuplicateActiveQueueEntryException;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.BindingStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.domain.valueobjects.EntryStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.GrantStatus;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.RoomStatus;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxDeadLetterRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxGroupBarrierRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRetryStateRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxCursorRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataSchedulerLeaseRepository;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

final class AdmissionPass3AimdAndRevocationTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
  private static final TransactionRunner DIRECT_TX =
      new TransactionRunner() {
        @Override
        public <T> T execute(java.util.function.Supplier<T> work) {
          return work.get();
        }
      };

  @Test
  void aud20RestrictedWaitingRoomRejectsNonMemberAndHandlesConcurrentDuplicateJoinIdempotently() {
    UUID campaignId = UUID.randomUUID();
    UUID vipGroup = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    WaitingRoom restricted =
        new WaitingRoom(
            campaignId,
            QueueOrderPolicy.FIFO,
            NOW.minusSeconds(1800),
            NOW.minusSeconds(600),
            NOW.plusSeconds(3600),
            300,
            RoomStatus.OPEN,
            true,
            null,
            NOW.minusSeconds(600),
            0L,
            1L,
            1L,
            "RESTRICTED",
            Set.of(vipGroup.toString()),
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(600));

    WaitingRoomRepository repo = mock(WaitingRoomRepository.class);
    when(repo.findRoom(campaignId)).thenReturn(Optional.of(restricted));

    JoinQueueHandler handler = new JoinQueueHandler(repo, UUID::randomUUID, DIRECT_TX, FIXED_CLOCK);

    // Non-member rejected with RESTRICTED_CAMPAIGN_FORBIDDEN
    AdmissionDomainException ex =
        assertThrows(
            AdmissionDomainException.class,
            () ->
                handler.handle(
                    new JoinQueueCommand(
                        campaignId, customerId, Set.of(UUID.randomUUID().toString()))));
    assertEquals("RESTRICTED_CAMPAIGN_FORBIDDEN", ex.code());

    // Eligible member racing on uq_queue_entries_active returns winning active entry idempotently
    QueueEntry winningEntry =
        new QueueEntry(
            UUID.randomUUID(),
            campaignId,
            customerId,
            EntryStatus.WAITING,
            false,
            NOW,
            7L,
            0L,
            NOW);
    when(repo.findActiveEntry(campaignId, customerId))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(winningEntry));
    when(repo.allocateNextRankAtomically(campaignId, NOW)).thenReturn(8L);
    when(repo.saveEntry(any())).thenThrow(new DuplicateActiveQueueEntryException("raced", null));

    var racedResult =
        handler.handle(new JoinQueueCommand(campaignId, customerId, Set.of(vipGroup.toString())));
    assertTrue(racedResult.existingEntry());
    assertEquals(7L, racedResult.assignedRank());
  }

  @Test
  @SuppressWarnings("unchecked")
  void aud20AimdFailsClosedOnStaleOrBackpressuredTelemetryAndBindFailureMarksRevokePending() {
    UUID campaignId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    UUID grantId = UUID.randomUUID();
    UUID customerId = UUID.randomUUID();
    WaitingRoom liveRoom =
        new WaitingRoom(
            campaignId,
            QueueOrderPolicy.FIFO,
            NOW.minusSeconds(1800),
            NOW.minusSeconds(600),
            NOW.plusSeconds(3600),
            300,
            RoomStatus.OPEN,
            true,
            null,
            NOW.minusSeconds(600),
            0L,
            10L,
            1L,
            "PUBLIC",
            Set.of(),
            1L,
            NOW.minusSeconds(3600),
            NOW.minusSeconds(600));

    var leaseRepo = mock(SpringDataSchedulerLeaseRepository.class);
    when(leaseRepo.findByLeaseKeyForUpdate(anyString())).thenReturn(Optional.empty());
    when(leaseRepo.saveAndFlush(any())).thenAnswer(inv -> inv.getArgument(0));

    WaitingRoomRepository repo = mock(WaitingRoomRepository.class);
    when(repo.findRoomsReadyToIssue(NOW)).thenReturn(List.of(liveRoom));
    when(repo.findPerformanceIdsByCampaignId(campaignId)).thenReturn(List.of(perfId));
    when(repo.countActiveUnusedGrants(campaignId, NOW)).thenReturn(0L);

    IssueGrantsHandler issueHandler = mock(IssueGrantsHandler.class);
    InventoryBindingGatewayPort invGateway = mock(InventoryBindingGatewayPort.class);

    // Stale capacity signal (> 10s old) MUST pause grant issuance (never invoke IssueGrantsHandler)
    when(invGateway.fetchCapacitySignals(List.of(perfId), 0))
        .thenReturn(Optional.of(new CapacitySignals(NOW.minusSeconds(20), 15L, 0L, 500, 0, false)));

    AdmissionRuntimeWorkers workers =
        new AdmissionRuntimeWorkers(
            true,
            false,
            "adm-test-1",
            mock(OpenWaitingRoomHandler.class),
            mock(FreezeCohortHandler.class),
            issueHandler,
            mock(CloseWaitingRoomHandler.class),
            mock(ExpireGrantsHandler.class),
            repo,
            invGateway,
            mock(SpringDataAdmissionKafkaOutboxRepository.class),
            mock(SpringDataAdmissionKafkaOutboxCursorRepository.class),
            leaseRepo,
            mock(SpringDataAdmissionInboxRepository.class),
            mock(SpringDataAdmissionInboxGroupBarrierRepository.class),
            mock(SpringDataAdmissionInboxRetryStateRepository.class),
            mock(SpringDataAdmissionInboxDeadLetterRepository.class),
            DIRECT_TX,
            mock(RedisAdmissionAcceleratedReadPort.class),
            mock(SqsClient.class),
            mock(KafkaTemplate.class),
            new ObjectMapper(),
            FIXED_CLOCK,
            "admission-commands.fifo",
            "catalog-replies.fifo",
            "campaign-replies.fifo",
            "ticketing.admission.events.v1");

    workers.runGrantIssuanceCycle();
    verify(issueHandler, never()).handle(any());

    // BindGrantHandler install failure marks revokePending=true and triggers best-effort revoke
    AdmissionGrant grant =
        new AdmissionGrant(
            grantId,
            campaignId,
            customerId,
            UUID.randomUUID(),
            GrantStatus.ISSUED,
            NOW.minusSeconds(10),
            NOW.plusSeconds(300),
            0L);
    when(repo.findGrantForUpdate(grantId)).thenReturn(Optional.of(grant));
    AtomicReference<GrantBinding> savedBinding = new AtomicReference<>();
    when(repo.findActiveOrRevokingBinding(grantId))
        .thenAnswer(inv -> Optional.ofNullable(savedBinding.get()));
    when(repo.findMaxBindingGeneration(grantId)).thenReturn(0L);
    when(repo.saveBinding(any()))
        .thenAnswer(
            inv -> {
              GrantBinding b = inv.getArgument(0);
              savedBinding.set(b);
              return b;
            });
    when(invGateway.installBinding(any(), anyInt(), anyString(), anyString(), any(), any(), any()))
        .thenThrow(new IllegalStateException("gRPC DEADLINE_EXCEEDED"));
    when(invGateway.revokeBinding(any(), anyInt(), anyString(), anyString())).thenReturn("UNKNOWN");

    GrantEvidenceSignerPort signer = mock(GrantEvidenceSignerPort.class);
    when(signer.signBindingEvidence(any(), any(), any(), any(), anyInt(), anyLong(), any()))
        .thenReturn("sig-evidence");

    BindGrantHandler bindHandler =
        new BindGrantHandler(repo, UUID::randomUUID, invGateway, signer, DIRECT_TX, FIXED_CLOCK);
    assertThrows(
        IllegalStateException.class,
        () -> bindHandler.handle(new BindGrantCommand(grantId, customerId, perfId, 0)));

    assertEquals(BindingStatus.REVOKED, savedBinding.get().status());
    assertTrue(savedBinding.get().revokePending());
    verify(invGateway, times(1)).revokeBinding(eq(perfId), eq(0), anyString(), anyString());

    // Pending revocation sweep clears revokePending once Inventory confirms UNUSED_REVOKED
    GrantBinding pendingRevoke =
        new GrantBinding(
            UUID.randomUUID(),
            grantId,
            perfId,
            0,
            1L,
            BindingStatus.REVOKED,
            "sig",
            true,
            NOW.minusSeconds(5),
            NOW,
            1L);
    when(repo.findPendingRevocationBindings(100)).thenReturn(List.of(pendingRevoke));
    when(invGateway.revokeBinding(
            eq(perfId), eq(0), eq(pendingRevoke.laneBindingKey()), anyString()))
        .thenReturn("UNUSED_REVOKED");
    workers.runBindingRevocationSweep();
    verify(repo, times(1)).clearBindingRevokePending(pendingRevoke.id(), NOW);

    // AUD-23 tracker filters archived groups and rejects suspended users in admission-service
    IdentityRevocationTracker tracker = new IdentityRevocationTracker(new ObjectMapper());
    UUID grp = UUID.randomUUID();
    tracker.applyEventJson(
        "{\"eventType\":\"CustomerGroupArchived\",\"groupId\":\"" + grp + "\"}", NOW);
    assertTrue(tracker.filterActiveGroups(customerId, Set.of(grp.toString()), NOW).isEmpty());
    tracker.applyEventJson(
        "{\"eventType\":\"UserSuspended\",\"userId\":\""
            + customerId
            + "\",\"eligibilityVersion\":2}",
        NOW);
    assertTrue(tracker.isUserRevoked(customerId, 2L, NOW));
    assertFalse(tracker.isUserRevoked(UUID.randomUUID(), 1L, NOW));
  }
}
