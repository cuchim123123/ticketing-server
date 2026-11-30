package ticketing.paymentegress.modules.egress.infrastructure.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.paymentegress.modules.egress.application.ports.outbound.EgressAuditLogger;

public final class StructuredEgressAuditLogger implements EgressAuditLogger {
  private static final Logger LOG = LoggerFactory.getLogger(StructuredEgressAuditLogger.class);

  @Override
  public void record(
      String providerCode,
      String method,
      String targetHost,
      String targetPath,
      int statusCode,
      long durationMs,
      String outcome) {
    LOG.info(
        "payment_egress provider={} method={} host={} path={} status={} durationMs={} outcome={}",
        providerCode,
        method,
        targetHost,
        targetPath,
        statusCode,
        durationMs,
        outcome);
  }
}
