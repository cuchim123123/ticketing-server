package ticketing.ticketing.modules.ticket.application.ports.outbound;

public interface TicketingMetricsPort {
  void recordIssuancePastCutoff();

  void recordCredentialsVerifiedAvailable();

  static TicketingMetricsPort noop() {
    return new TicketingMetricsPort() {
      @Override
      public void recordIssuancePastCutoff() {}

      @Override
      public void recordCredentialsVerifiedAvailable() {}
    };
  }
}
