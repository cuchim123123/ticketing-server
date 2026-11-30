package ticketing.inventoryreservation.configuration;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "ticketing.runtime")
public record RuntimeProperties(
    @NotBlank String serviceName,
    @NotNull Duration shutdownGracePeriod,
    @NotNull Duration probeTimeout,
    @Min(1) @Max(256) int maxConcurrentProbes,
    @NotNull Duration otelExportTimeout) {
  private static final Duration MAX_SHUTDOWN_GRACE = Duration.ofSeconds(60);
  private static final Duration MAX_PROBE_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration MAX_EXPORT_TIMEOUT = Duration.ofSeconds(10);

  public RuntimeProperties {
    if (shutdownGracePeriod != null
        && (shutdownGracePeriod.isNegative()
            || shutdownGracePeriod.isZero()
            || shutdownGracePeriod.compareTo(MAX_SHUTDOWN_GRACE) > 0)) {
      throw new IllegalArgumentException(
          "ticketing.runtime.shutdown-grace-period must be between 1ms and 60s");
    }
    if (probeTimeout != null
        && (probeTimeout.isNegative()
            || probeTimeout.isZero()
            || probeTimeout.compareTo(MAX_PROBE_TIMEOUT) > 0)) {
      throw new IllegalArgumentException(
          "ticketing.runtime.probe-timeout must be between 1ms and 10s");
    }
    if (otelExportTimeout != null
        && (otelExportTimeout.isNegative()
            || otelExportTimeout.isZero()
            || otelExportTimeout.compareTo(MAX_EXPORT_TIMEOUT) > 0)) {
      throw new IllegalArgumentException(
          "ticketing.runtime.otel-export-timeout must be between 1ms and 10s");
    }
  }
}
