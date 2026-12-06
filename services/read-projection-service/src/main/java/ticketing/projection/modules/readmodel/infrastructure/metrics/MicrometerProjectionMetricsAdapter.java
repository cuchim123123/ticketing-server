package ticketing.projection.modules.readmodel.infrastructure.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Objects;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionMetricsPort;

/** Micrometer adapter backing real read-projection privacy purge failure and lag metrics. */
public final class MicrometerProjectionMetricsAdapter implements ProjectionMetricsPort {
  private final Counter privacyPurgeFailures;
  private final Timer projectionLag;

  public MicrometerProjectionMetricsAdapter(MeterRegistry meterRegistry) {
    Objects.requireNonNull(meterRegistry, "meterRegistry required");
    this.privacyPurgeFailures =
        Counter.builder("ticketing_projection_privacy_purge_failures").register(meterRegistry);
    this.projectionLag =
        Timer.builder("ticketing_projection_lag")
            .publishPercentileHistogram()
            .register(meterRegistry);
  }

  @Override
  public void incrementPrivacyPurgeFailure() {
    privacyPurgeFailures.increment();
  }

  @Override
  public void recordProjectionLag(Duration lag) {
    if (lag != null && !lag.isNegative()) {
      projectionLag.record(lag);
    }
  }
}
