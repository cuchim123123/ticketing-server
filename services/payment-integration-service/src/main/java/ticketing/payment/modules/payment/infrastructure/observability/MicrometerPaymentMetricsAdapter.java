package ticketing.payment.modules.payment.infrastructure.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentMetricsPort;

public final class MicrometerPaymentMetricsAdapter implements PaymentMetricsPort {
  private final MeterRegistry meterRegistry;
  private final Counter quarantinedCounter;
  private final Counter safeReleaseCounter;

  public MicrometerPaymentMetricsAdapter(MeterRegistry meterRegistry) {
    this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry required");
    this.quarantinedCounter =
        Counter.builder("ticketing_payment_quarantined").register(meterRegistry);
    this.safeReleaseCounter =
        Counter.builder("ticketing_payment_safe_release_authorized").register(meterRegistry);
    // Register default tagged series at startup so dashboards/alerts resolve cleanly before first
    // traffic while still incrementing real counts on live events.
    Counter.builder("ticketing_payment_attempts")
        .tags("provider", "stripe", "outcome", "initiated")
        .register(meterRegistry);
    Counter.builder("ticketing_payment_refunds_succeeded")
        .tag("provider", "stripe")
        .register(meterRegistry);
  }

  @Override
  public void recordQuarantined() {
    quarantinedCounter.increment();
  }

  @Override
  public void recordAttempt(String providerCode, String outcome) {
    String prov = (providerCode == null || providerCode.isBlank()) ? "unknown" : providerCode;
    String out = (outcome == null || outcome.isBlank()) ? "unknown" : outcome;
    Counter.builder("ticketing_payment_attempts")
        .tags("provider", prov, "outcome", out)
        .register(meterRegistry)
        .increment();
  }

  @Override
  public void recordSafeReleaseAuthorized() {
    safeReleaseCounter.increment();
  }

  @Override
  public void recordRefundSucceeded(String providerCode) {
    String prov = (providerCode == null || providerCode.isBlank()) ? "unknown" : providerCode;
    Counter.builder("ticketing_payment_refunds_succeeded")
        .tag("provider", prov)
        .register(meterRegistry)
        .increment();
  }
}
