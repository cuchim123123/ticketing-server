package ticketing.ticketing.modules.ticket.infrastructure.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingMetricsPort;

public final class MicrometerTicketingMetricsAdapter implements TicketingMetricsPort {
  private final Counter issuancePastCutoff;
  private final Counter credentialsVerifiedAvailable;

  public MicrometerTicketingMetricsAdapter(MeterRegistry meterRegistry) {
    Objects.requireNonNull(meterRegistry, "meterRegistry required");
    this.issuancePastCutoff =
        Counter.builder("ticketing_issuance_past_cutoff").register(meterRegistry);
    this.credentialsVerifiedAvailable =
        Counter.builder("ticketing_credentials_verified_available").register(meterRegistry);
  }

  @Override
  public void recordIssuancePastCutoff() {
    issuancePastCutoff.increment();
  }

  @Override
  public void recordCredentialsVerifiedAvailable() {
    credentialsVerifiedAvailable.increment();
  }
}
