package ticketing.payment.modules.payment.infrastructure.providers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.domain.valueobjects.PaymentProviderCapabilities;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;

final class ProviderRegistryTest {
  @Test
  void selectsByCapabilitiesAndRetainsDisabledProviderForReconciliation() {
    PaymentProviderPort disabledProvider =
        stubPort(
            new PaymentProviderCapabilities(
                ProviderCode.of("legacy_bank"),
                "Legacy Bank",
                false,
                Set.of("VND"),
                false,
                false,
                false,
                true,
                true));
    PaymentProviderPort activeWallet =
        stubPort(
            new PaymentProviderCapabilities(
                ProviderCode.of("momo"),
                "MoMo",
                true,
                Set.of("VND"),
                true,
                false,
                false,
                true,
                true));
    PaymentProviderPort activeCard =
        stubPort(
            new PaymentProviderCapabilities(
                ProviderCode.of("stripe"),
                "Stripe",
                true,
                Set.of("USD", "VND"),
                true,
                true,
                true,
                true,
                true));

    ConfiguredPaymentProviderRegistry registry =
        new ConfiguredPaymentProviderRegistry(List.of(disabledProvider, activeWallet, activeCard));

    // Disabled provider cannot be selected for new payments, but stays reachable for reconciliation
    assertTrue(
        registry
            .selectEnabledCapableProvider(ProviderCode.of("legacy_bank"), "VND", false)
            .isEmpty());
    assertTrue(
        registry.findRegisteredForReconciliation(ProviderCode.of("legacy_bank")).isPresent());

    // Capability-aware selection picks Stripe when explicit cancellation is required
    var cancelCapable = registry.selectEnabledCapableProvider(null, "VND", true);
    assertTrue(cancelCapable.isPresent());
    assertEquals(ProviderCode.of("stripe"), cancelCapable.get().capabilities().providerCode());
  }

  private static PaymentProviderPort stubPort(PaymentProviderCapabilities capabilities) {
    return new PaymentProviderPort() {
      @Override
      public PaymentProviderCapabilities capabilities() {
        return capabilities;
      }

      @Override
      public ProviderInitiationOutcome initiateCharge(ProviderInitiationRequest request) {
        throw new UnsupportedOperationException();
      }

      @Override
      public ProviderStatusOutcome queryStatus(String providerReference, String idempotencyKey) {
        throw new UnsupportedOperationException();
      }

      @Override
      public ProviderCancelOutcome cancelCharge(String providerReference, String idempotencyKey) {
        throw new UnsupportedOperationException();
      }

      @Override
      public ProviderRefundOutcome refundCharge(ProviderRefundRequest request) {
        throw new UnsupportedOperationException();
      }

      @Override
      public VerifiedWebhookEvent verifyAndParseWebhook(
          String rawBody, Map<String, String> headers, Instant receivedAt) {
        throw new UnsupportedOperationException();
      }
    };
  }
}
