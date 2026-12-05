package ticketing.payment.modules.payment.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.payment.modules.payment.domain.aggregates.PaymentSession;
import ticketing.payment.modules.payment.domain.entities.PaymentAttempt;
import ticketing.payment.modules.payment.domain.entities.RefundOperation;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;
import ticketing.payment.modules.payment.domain.valueobjects.CollectionStatus;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentAttemptId;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentMoney;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentSessionId;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderOutcomeClassification;
import ticketing.payment.modules.payment.domain.valueobjects.RefundOperationId;

final class PaymentDomainTest {
  private static final PaymentProviderCapabilities STRIPE =
      new PaymentProviderCapabilities(
          ProviderCode.of("stripe"),
          "Stripe",
          true,
          Set.of("USD", "VND"),
          true,
          true,
          true,
          true,
          true);

  private static final PaymentProviderCapabilities ZALOPAY =
      new PaymentProviderCapabilities(
          ProviderCode.of("zalopay"),
          "ZaloPay",
          true,
          Set.of("VND"),
          true,
          false,
          false,
          true,
          true);

  @Test
  void enforcesSingleUnresolvedAttemptAndBlocksProviderSwitchingUntilResolved() {
    Instant t0 = Instant.parse("2026-12-01T10:00:00Z");
    PaymentSession session =
        PaymentSession.open(
            new PaymentSessionId(UUID.randomUUID()),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            new PaymentMoney(500_000L, "VND"),
            t0);

    PaymentAttempt first =
        session.registerAttempt(
            new PaymentAttemptId(UUID.randomUUID()), STRIPE, "idem-1", t0.plusSeconds(1));
    assertEquals(CollectionStatus.UNRESOLVED, session.collectionStatus());
    assertFalse(session.isSafeForUnpaidRelease());

    // INV-013 / ADR-001: Cannot open second attempt or switch to ZaloPay while Stripe is unresolved
    assertThrows(
        PaymentDomainException.class,
        () ->
            session.registerAttempt(
                new PaymentAttemptId(UUID.randomUUID()), ZALOPAY, "idem-2", t0.plusSeconds(2)));

    // INV-012: UNKNOWN_OR_NOT_FOUND MUST keep attempt unresolved and NOT safe for unpaid release
    session.recordProviderOutcome(
        first.id(),
        ProviderCode.of("stripe"),
        ProviderOutcomeClassification.UNKNOWN_OR_NOT_FOUND,
        "pi_123",
        "PROVIDER_404",
        t0.plusSeconds(3));
    session.closeInitiationGate(t0.plusSeconds(4));
    assertFalse(session.isSafeForUnpaidRelease());

    // ADR-001: Cannot reconcile Stripe attempt with ZaloPay evidence
    assertThrows(
        PaymentDomainException.class,
        () ->
            session.recordProviderOutcome(
                first.id(),
                ProviderCode.of("zalopay"),
                ProviderOutcomeClassification.DEFINITIVELY_FAILED,
                "zp_999",
                "WRONG_PROVIDER",
                t0.plusSeconds(5)));

    // Once Stripe definitively fails AND gate is CLOSED -> safe for unpaid release!
    session.recordProviderOutcome(
        first.id(),
        ProviderCode.of("stripe"),
        ProviderOutcomeClassification.DEFINITIVELY_FAILED,
        "pi_123",
        "CARD_DECLINED",
        t0.plusSeconds(6));
    assertTrue(session.isSafeForUnpaidRelease());
  }

  @Test
  void preservesCollectedProviderForRefundsEnforcesCapabilitiesAndQuarantinesLateCollection() {
    Instant t0 = Instant.parse("2026-12-01T10:00:00Z");
    PaymentSession session =
        PaymentSession.open(
            new PaymentSessionId(UUID.randomUUID()),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            new PaymentMoney(500_000L, "VND"),
            t0);

    // Attempt 1 on Stripe definitively fails; Attempt 2 may select ZaloPay cleanly while gate OPEN
    PaymentAttempt attempt1 =
        session.registerAttempt(
            new PaymentAttemptId(UUID.randomUUID()), STRIPE, "idem-a1", t0.plusSeconds(1));
    session.recordProviderOutcome(
        attempt1.id(),
        ProviderCode.of("stripe"),
        ProviderOutcomeClassification.DEFINITIVELY_FAILED,
        "pi_fail",
        "DECLINED",
        t0.plusSeconds(2));

    PaymentAttempt attempt2 =
        session.registerAttempt(
            new PaymentAttemptId(UUID.randomUUID()), ZALOPAY, "idem-a2", t0.plusSeconds(3));

    // Close gate while attempt 2 is still unresolved, then late collection arrives -> quarantine!
    session.closeInitiationGate(t0.plusSeconds(4));
    boolean quarantined =
        session.recordProviderOutcome(
            attempt2.id(),
            ProviderCode.of("zalopay"),
            ProviderOutcomeClassification.CONFIRMED_COLLECTED,
            "zp_paid_1",
            null,
            t0.plusSeconds(5));
    assertTrue(quarantined);
    assertEquals(CollectionStatus.COLLECTED, session.collectionStatus());
    assertEquals(ProviderCode.of("zalopay"), session.collectedProviderCode());
    assertFalse(session.isSafeForUnpaidRelease());

    // INV-008: Cannot revert CONFIRMED_COLLECTED
    assertThrows(
        PaymentDomainException.class,
        () ->
            session.recordProviderOutcome(
                attempt2.id(),
                ProviderCode.of("zalopay"),
                ProviderOutcomeClassification.DEFINITIVELY_FAILED,
                "zp_paid_1",
                "LATE_FAIL",
                t0.plusSeconds(6)));

    // ADR-001: Refund MUST target collected provider (ZaloPay), never Stripe
    assertThrows(
        PaymentDomainException.class,
        () ->
            session.requestRefund(
                new RefundOperationId(UUID.randomUUID()),
                new PaymentMoney(500_000L, "VND"),
                STRIPE,
                "LATE_PAYMENT_AUTO_REFUND",
                "ref-1",
                t0.plusSeconds(7)));

    // Capability enforcement: ZaloPay does not support partial refund
    assertThrows(
        PaymentDomainException.class,
        () ->
            session.requestRefund(
                new RefundOperationId(UUID.randomUUID()),
                new PaymentMoney(200_000L, "VND"),
                ZALOPAY,
                "PARTIAL",
                "ref-2",
                t0.plusSeconds(8)));

    // Full refund on collected provider ZaloPay succeeds
    RefundOperation refund =
        session.requestRefund(
            new RefundOperationId(UUID.randomUUID()),
            new PaymentMoney(500_000L, "VND"),
            ZALOPAY,
            "LATE_PAYMENT_AUTO_REFUND",
            "ref-3",
            t0.plusSeconds(9));
    assertEquals(ProviderCode.of("zalopay"), refund.providerCode());
  }

  @Test
  void enforcesCheckoutDeadlineAndSeparatesCv25LateCollectionFromPostReleaseQuarantine() {
    Instant t0 = Instant.parse("2026-12-01T10:00:00Z");
    Instant deadline = t0.plusSeconds(300);
    PaymentSession expired =
        PaymentSession.open(
            new PaymentSessionId(UUID.randomUUID()),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            new PaymentMoney(500_000L, "VND"),
            deadline,
            t0);
    assertThrows(
        PaymentDomainException.class,
        () ->
            expired.registerAttempt(
                new PaymentAttemptId(UUID.randomUUID()), STRIPE, "idem-exp", deadline));

    // CV-25: Gate closed BEFORE ReleaseAuthorization -> late collection is NOT quarantined
    PaymentSession cv25 =
        PaymentSession.open(
            new PaymentSessionId(UUID.randomUUID()),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            new PaymentMoney(500_000L, "VND"),
            deadline,
            t0);
    PaymentAttempt att =
        cv25.registerAttempt(
            new PaymentAttemptId(UUID.randomUUID()), STRIPE, "idem-cv25", t0.plusSeconds(10));
    cv25.closeInitiationGate(t0.plusSeconds(20));
    boolean quarantinedBeforeRelease =
        cv25.recordProviderOutcome(
            att.id(),
            ProviderCode.of("stripe"),
            ProviderOutcomeClassification.CONFIRMED_COLLECTED,
            "pi_cv25",
            "succeeded",
            false,
            t0.plusSeconds(25));
    assertFalse(quarantinedBeforeRelease);
    assertEquals(CollectionStatus.COLLECTED, cv25.collectionStatus());

    // Post-release late collection -> MUST quarantine
    PaymentSession postRelease =
        PaymentSession.open(
            new PaymentSessionId(UUID.randomUUID()),
            UUID.randomUUID(),
            UUID.randomUUID(),
            UUID.randomUUID(),
            new PaymentMoney(500_000L, "VND"),
            deadline,
            t0);
    PaymentAttempt att2 =
        postRelease.registerAttempt(
            new PaymentAttemptId(UUID.randomUUID()), STRIPE, "idem-post", t0.plusSeconds(10));
    postRelease.closeInitiationGate(t0.plusSeconds(20));
    boolean quarantinedAfterRelease =
        postRelease.recordProviderOutcome(
            att2.id(),
            ProviderCode.of("stripe"),
            ProviderOutcomeClassification.CONFIRMED_COLLECTED,
            "pi_post",
            "succeeded",
            true,
            t0.plusSeconds(25));
    assertTrue(quarantinedAfterRelease);
  }
}
