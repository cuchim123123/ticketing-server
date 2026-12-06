package ticketing.projection.modules.readmodel.application.ports.outbound;

import java.time.Duration;

/** Outbound port for authoritative read-projection privacy and lag telemetry (AUD-13). */
public interface ProjectionMetricsPort {
  ProjectionMetricsPort NOOP =
      new ProjectionMetricsPort() {
        @Override
        public void incrementPrivacyPurgeFailure() {}

        @Override
        public void recordProjectionLag(Duration lag) {}
      };

  void incrementPrivacyPurgeFailure();

  void recordProjectionLag(Duration lag);
}
