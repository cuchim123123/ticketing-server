package ticketing.paymentegress.modules.egress.application.commands.forwardegress;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import ticketing.paymentegress.modules.egress.application.models.OutboundProviderResponse;
import ticketing.paymentegress.modules.egress.application.ports.outbound.EgressAuditLogger;
import ticketing.paymentegress.modules.egress.application.ports.outbound.OutboundHttpsClient;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;
import ticketing.paymentegress.modules.egress.domain.policies.EgressDestinationPolicy;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;

public final class ForwardEgressHandler {
  private final EgressDestinationPolicy policy;
  private final OutboundHttpsClient httpsClient;
  private final EgressAuditLogger auditLogger;
  private final int defaultTimeoutMs;
  private final Clock clock;

  public ForwardEgressHandler(
      EgressDestinationPolicy policy,
      OutboundHttpsClient httpsClient,
      EgressAuditLogger auditLogger,
      int defaultTimeoutMs,
      Clock clock) {
    this.policy = Objects.requireNonNull(policy, "policy required");
    this.httpsClient = Objects.requireNonNull(httpsClient, "httpsClient required");
    this.auditLogger = Objects.requireNonNull(auditLogger, "auditLogger required");
    this.defaultTimeoutMs = defaultTimeoutMs;
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public ForwardEgressResult handle(ForwardEgressCommand command) {
    Objects.requireNonNull(command, "command required");
    int timeoutMs = command.timeoutMs() == null ? defaultTimeoutMs : command.timeoutMs();
    long startMs = clock.millis();
    ValidatedEndpoint validated;
    try {
      validated =
          policy.validateDestination(
              command.providerCode(), command.method(), command.targetUrl(), timeoutMs);
    } catch (EgressPolicyViolationException ex) {
      auditLogger.record(
          command.providerCode(),
          command.method(),
          "BLOCKED",
          EgressDestinationPolicy.redactQueryString(command.targetUrl()),
          403,
          Math.max(0L, clock.millis() - startMs),
          "BLOCKED_POLICY");
      throw ex;
    }

    try {
      OutboundProviderResponse response =
          httpsClient.execute(
              command.method(),
              validated,
              command.headers(),
              command.body(),
              Duration.ofMillis(timeoutMs));
      long elapsed = Math.max(0L, clock.millis() - startMs);
      auditLogger.record(
          command.providerCode(),
          command.method(),
          validated.host(),
          validated.redactedPath(),
          response.statusCode(),
          elapsed,
          response.statusCode() < 500 ? "COMPLETED" : "UPSTREAM_ERROR");
      return new ForwardEgressResult(response.statusCode(), response.headers(), response.body());
    } catch (EgressPolicyViolationException ex) {
      auditLogger.record(
          command.providerCode(),
          command.method(),
          validated.host(),
          validated.redactedPath(),
          403,
          Math.max(0L, clock.millis() - startMs),
          "BLOCKED_NETWORK");
      throw ex;
    }
  }
}
