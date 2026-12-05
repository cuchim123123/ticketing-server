package ticketing.paymentegress.configuration;

import java.time.Clock;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.paymentegress.modules.egress.application.commands.forwardegress.ForwardEgressHandler;
import ticketing.paymentegress.modules.egress.application.ports.outbound.EgressAuditLogger;
import ticketing.paymentegress.modules.egress.application.ports.outbound.OutboundHttpsClient;
import ticketing.paymentegress.modules.egress.domain.policies.EgressDestinationPolicy;
import ticketing.paymentegress.modules.egress.infrastructure.audit.StructuredEgressAuditLogger;
import ticketing.paymentegress.modules.egress.infrastructure.http.JdkOutboundHttpsClient;

@Configuration
public class EgressModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  FilterRegistrationBean<InternalEgressAuthFilter> internalEgressAuthFilter(
      EgressProperties props) {
    FilterRegistrationBean<InternalEgressAuthFilter> reg =
        new FilterRegistrationBean<>(
            new InternalEgressAuthFilter(
                props.internalAuthToken(), props.allowInsecureLocalForTests()));
    reg.setOrder(1);
    return reg;
  }

  @Bean
  EgressDestinationPolicy egressDestinationPolicy(EgressProperties props) {
    return new EgressDestinationPolicy(
        props.allowedHosts(),
        props.providerAllowedHosts(),
        props.allowInsecureLocalForTests(),
        props.maxTimeoutMs());
  }

  @Bean
  OutboundHttpsClient outboundHttpsClient(EgressProperties props) {
    return new JdkOutboundHttpsClient(
        props.allowInsecureLocalForTests(), props.effectiveMaxResponseBytes());
  }

  @Bean
  EgressAuditLogger egressAuditLogger() {
    return new StructuredEgressAuditLogger();
  }

  @Bean
  ForwardEgressHandler forwardEgressHandler(
      EgressDestinationPolicy policy,
      OutboundHttpsClient httpsClient,
      EgressAuditLogger auditLogger,
      EgressProperties props,
      Clock clock) {
    return new ForwardEgressHandler(
        policy, httpsClient, auditLogger, props.defaultTimeoutMs(), clock);
  }
}
