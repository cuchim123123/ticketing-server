package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.time.Instant;

public interface AdmissionMetricsPort {
  void recordGrantsIssued(int count);

  void recordCapacitySignalObserved(Instant observedAt);

  static AdmissionMetricsPort noop() {
    return new AdmissionMetricsPort() {
      @Override
      public void recordGrantsIssued(int count) {}

      @Override
      public void recordCapacitySignalObserved(Instant observedAt) {}
    };
  }
}
