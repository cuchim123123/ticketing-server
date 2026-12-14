package ticketing.identity.modules.account;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionCommand;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionHandler;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserCommand;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserHandler;
import ticketing.identity.modules.account.application.exceptions.InvalidSessionException;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.DisplayName;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;
import ticketing.identity.modules.account.domain.valueobjects.UserStatus;
import ticketing.identity.modules.customergroup.application.exceptions.GroupMemberUserNotFoundException;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.CustomerGroupPersistenceMapper;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.JpaCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataMembershipOperations;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

final class IdentityPass3SuspensionAndGroupsTest {
  private static final Instant NOW = Instant.parse("2027-01-10T10:00:00Z");
  private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

  @Test
  void aud23SuspendUserRevokesSessionsEmitsOutboxAndSuspendedRefreshCommitsRevocationBefore401() {
    UUID userId = UUID.randomUUID();
    User active =
        User.register(
            new UserId(userId), new Email("alice@example.com"), new DisplayName("Alice"), NOW);

    UserRepository userRepo = mock(UserRepository.class);
    RefreshSessionStore sessions = mock(RefreshSessionStore.class);
    IdentityOutboxPort outbox = mock(IdentityOutboxPort.class);
    TransactionRunner tx =
        new TransactionRunner() {
          @Override
          public <T> T execute(java.util.function.Supplier<T> work) {
            return work.get();
          }
        };

    when(userRepo.findById(new UserId(userId))).thenReturn(Optional.of(active));
    when(userRepo.updateUser(any())).thenAnswer(inv -> inv.getArgument(0));
    when(sessions.revokeAllForUser(new UserId(userId), NOW)).thenReturn(2);

    SuspendUserHandler suspendHandler =
        new SuspendUserHandler(userRepo, sessions, outbox, tx, FIXED_CLOCK);
    var res = suspendHandler.handle(new SuspendUserCommand(userId, "ABUSE"));

    assertEquals("SUSPENDED", res.status());
    assertEquals(2L, res.eligibilityVersion());
    verify(sessions, times(1)).revokeAllForUser(new UserId(userId), NOW);
    verify(outbox, times(1)).recordUserSuspended(any(User.class), eq(NOW));

    // RefreshSessionHandler MUST commit revokeAllForUser WITHOUT throwing inside TransactionRunner!
    AtomicBoolean txCompletedWithoutException = new AtomicBoolean(false);
    TransactionRunner verifyingTx =
        new TransactionRunner() {
          @Override
          public <T> T execute(java.util.function.Supplier<T> work) {
            T val = work.get();
            txCompletedWithoutException.set(true);
            return val;
          }
        };
    User suspended =
        User.reconstitute(
            new UserId(userId),
            new Email("alice@example.com"),
            new DisplayName("Alice"),
            UserStatus.SUSPENDED,
            Set.of(RoleCode.CUSTOMER),
            2L,
            1L,
            NOW.minusSeconds(60),
            NOW);
    when(userRepo.findById(new UserId(userId))).thenReturn(Optional.of(suspended));
    when(sessions.rotate("raw-refresh-token", NOW))
        .thenReturn(
            Optional.of(new RefreshSessionStore.RotatedSession(new UserId(userId), "tok2")));

    RefreshSessionHandler refreshHandler =
        new RefreshSessionHandler(
            sessions, userRepo, mock(AccessTokenIssuer.class), verifyingTx, FIXED_CLOCK);

    assertThrows(
        InvalidSessionException.class,
        () -> refreshHandler.handle(new RefreshSessionCommand("raw-refresh-token")));
    assertTrue(
        txCompletedWithoutException.get(),
        "Transaction MUST commit revocation before throwing InvalidSessionException");
    verify(sessions, times(2)).revokeAllForUser(new UserId(userId), NOW);
  }

  @Test
  void aud23GroupMembershipRejectsUnknownUser404HandlesDuplicateIdempotentlyAndBulkArchives() {
    UUID groupId = UUID.randomUUID();
    UUID missingUser = UUID.randomUUID();
    UUID existingUser = UUID.randomUUID();

    var groupRepo = mock(SpringDataCustomerGroupRepository.class);
    var ops = mock(SpringDataMembershipOperations.class);
    JpaCustomerGroupRepository repo =
        new JpaCustomerGroupRepository(groupRepo, ops, new CustomerGroupPersistenceMapper());

    when(ops.userExists(missingUser)).thenReturn(0L);
    assertThrows(
        GroupMemberUserNotFoundException.class,
        () -> repo.addMembership(new GroupId(groupId), missingUser, NOW));

    // Duplicate insert returns 0 from ON CONFLICT DO NOTHING -> idempotent false, no outbox spam
    when(ops.userExists(existingUser)).thenReturn(1L);
    when(ops.insertMembership(groupId, existingUser, NOW)).thenReturn(0);
    assertFalse(repo.addMembership(new GroupId(groupId), existingUser, NOW));
    verify(ops, never()).incrementEligibilityVersion(any(), any());

    // Bulk archive runs single set-based SQL update + 1 CustomerGroupArchived outbox event
    when(ops.incrementEligibilityVersionForGroupMembers(groupId, NOW)).thenReturn(5000);
    when(ops.allocateKafkaOutboxSequence(groupId.toString(), NOW)).thenReturn(1L);
    repo.onGroupArchived(new GroupId(groupId), NOW);
    verify(ops, times(1)).incrementEligibilityVersionForGroupMembers(groupId, NOW);
    verify(ops, never()).findMemberIdsByGroupId(any());
    verify(ops, times(1))
        .insertOutbox(
            any(),
            eq("CustomerGroup"),
            eq(groupId),
            anyLong(),
            eq("CustomerGroupArchived"),
            eq(groupId.toString()),
            eq(1L),
            anyString(),
            eq(NOW));
  }
}
