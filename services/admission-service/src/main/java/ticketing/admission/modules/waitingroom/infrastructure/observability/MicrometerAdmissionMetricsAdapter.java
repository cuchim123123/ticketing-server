package ticketing.admission.modules.waitingroom.infrastructure.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionMetricsPort;

public final class MicrometerAdmissionMetricsAdapter implements AdmissionMetricsPort {
  private final Counter grantsIssuedCounter;
  private final AtomicReference<Instant> lastObservedSignalAt = new AtomicReference<>();

  public MicrometerAdmissionMetricsAdapter(MeterRegistry meterRegistry, Clock clock) {
    Objects.requireNonNull(meterRegistry, "meterRegistry required");
    Objects.requireNonNull(clock, "clock required");
    this.grantsIssuedCounter =
        Counter.builder("ticketing_admission_grants_issued").register(meterRegistry);
    Gauge.builder(
            "ticketing_admission_capacity_signal_age_seconds",
            lastObservedSignalAt,
            ref -> {
              Instant observed = ref.get();
              if (observed == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(observed, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
  }

  @Override
  public void recordGrantsIssued(int count) {
    if (count > 0) {
      grantsIssuedCounter.increment(count);
    }
  }

  @Override
  public void recordCapacitySignalObserved(Instant observedAt) {
    if (observedAt != null) {
      lastObservedSignalAt.accumulateAndGet(
          observedAt, (prev, next) -> (prev == null || next.isAfter(prev)) ? next : prev);
    }
  }
}
