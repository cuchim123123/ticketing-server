package ticketing.paymentegress.modules.egress.application.ports.outbound;

public interface EgressAuditLogger {
  void record(
      String providerCode,
      String method,
      String targetHost,
      String targetPath,
      int statusCode,
      long durationMs,
      String outcome);
}
