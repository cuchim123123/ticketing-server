package ticketing.identity.modules.account.infrastructure.messaging;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityKafkaOutboxCursorJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.IdentityKafkaOutboxJpaEntity;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxCursorRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentitySchedulerLeaseRepository;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

final class IdentityPass1OutboxRelayTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC);

  @Test
  @SuppressWarnings("unchecked")
  void relaysContiguousKafkaOutboxInSequenceOrderOutsideDbTxAndPrunesInCdcMode() {
    var outboxRepo = mock(SpringDataIdentityKafkaOutboxRepository.class);
    var cursorRepo = mock(SpringDataIdentityKafkaOutboxCursorRepository.class);
    var leaseRepo = mock(SpringDataIdentitySchedulerLeaseRepository.class);
    var kafka = mock(KafkaTemplate.class);

    UUID userId = UUID.randomUUID();
    Instant now = FIXED_CLOCK.instant();
    var cursor = mock(IdentityKafkaOutboxCursorJpaEntity.class);
    when(cursor.getGroupKey()).thenReturn(userId.toString());
    when(cursor.getLastPublishedSeq()).thenReturn(0L);
    when(cursor.getLastIssuedSeq()).thenReturn(2L);
    when(cursor.getFenceToken()).thenReturn(7L);
    when(cursor.getAttemptCount()).thenReturn(0);
    when(cursorRepo.claimReadyGroups(anyString(), any(), any(), anyInt()))
        .thenReturn(List.of(cursor));

    var row1 =
        new IdentityKafkaOutboxJpaEntity(
            UUID.randomUUID(),
            "User",
            userId,
            1L,
            "UserRegistered",
            "ticketing.identity.events.v1",
            userId.toString(),
            1L,
            UUID.randomUUID(),
            UUID.randomUUID(),
            "{\"eventType\":\"UserRegistered\",\"userId\":\"" + userId + "\"}",
            now);
    var row2 =
        new IdentityKafkaOutboxJpaEntity(
            UUID.randomUUID(),
            "User",
            userId,
            2L,
            "UserAccessChanged",
            "ticketing.identity.events.v1",
            userId.toString(),
            2L,
            UUID.randomUUID(),
            UUID.randomUUID(),
            "{\"eventType\":\"UserAccessChanged\",\"userId\":\"" + userId + "\"}",
            now);
    when(outboxRepo.findContiguousRange(eq(userId.toString()), eq(0L), eq(2L), anyInt()))
        .thenReturn(List.of(row1, row2));
    when(kafka.send(anyString(), anyString(), anyString()))
        .thenReturn(CompletableFuture.completedFuture(null));

    IdentityOutboxRelayWorker worker =
        new IdentityOutboxRelayWorker(
            false,
            true,
            outboxRepo,
            cursorRepo,
            leaseRepo,
            new ImmediateTxRunner(),
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "ticketing.identity.events.v1");

    worker.relayPending();

    verify(kafka, times(2))
        .send(eq("ticketing.identity.events.v1"), eq(userId.toString()), anyString());
    verify(outboxRepo, times(1)).markPublishedUpTo(eq(userId.toString()), eq(2L), any());
    verify(cursorRepo, times(1)).completeGroupBatch(eq(userId.toString()), eq(7L), eq(2L), any());

    // CDC mode still prunes expired rows via pruneCdcBefore
    when(leaseRepo.findByLeaseNameForUpdate("identity-kafka-outbox-prune"))
        .thenReturn(Optional.empty());
    IdentityOutboxRelayWorker cdcWorker =
        new IdentityOutboxRelayWorker(
            false,
            false,
            outboxRepo,
            cursorRepo,
            leaseRepo,
            new ImmediateTxRunner(),
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "ticketing.identity.events.v1");
    cdcWorker.pruneKafkaOutbox();
    verify(outboxRepo, times(1)).pruneCdcBefore(any());
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }

    @Override
    public void run(Runnable action) {
      action.run();
    }
  }
}
