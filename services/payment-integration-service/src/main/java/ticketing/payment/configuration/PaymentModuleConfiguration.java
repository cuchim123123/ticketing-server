package ticketing.payment.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingHandler;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersHandler;
import ticketing.payment.modules.payment.application.queries.listquarantinedpayments.ListQuarantinedPaymentsHandler;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataClosureTombstoneRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentQuarantineRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataWebhookInboxRepository;
import ticketing.payment.modules.payment.infrastructure.providers.ConfiguredPaymentProviderRegistry;

@Configuration
public class PaymentModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  HmacJwtVerifier hmacJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new HmacJwtVerifier(props.issuer(), props.signingSecret(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(HmacJwtVerifier jwtVerifier, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, clock);
  }

  @Bean
  PaymentProviderRegistry paymentProviderRegistry(List<PaymentProviderPort> providerAdapters) {
    return new ConfiguredPaymentProviderRegistry(providerAdapters);
  }

  @Bean
  PaymentSessionRepository paymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      Clock clock) {
    return new JpaPaymentSessionRepository(
        sessionRepository,
        attemptRepository,
        tombstoneRepository,
        webhookInboxRepository,
        quarantineRepository,
        clock);
  }

  @Bean
  ListPaymentProvidersHandler listPaymentProvidersHandler(
      PaymentProviderRegistry providerRegistry) {
    return new ListPaymentProvidersHandler(providerRegistry);
  }

  @Bean
  GetPaymentSessionByBookingHandler getPaymentSessionByBookingHandler(
      PaymentSessionRepository sessionRepository) {
    return new GetPaymentSessionByBookingHandler(sessionRepository);
  }

  @Bean
  CloseInitiationGateHandler closeInitiationGateHandler(
      PaymentSessionRepository sessionRepository, Clock clock) {
    return new CloseInitiationGateHandler(sessionRepository, clock);
  }

  @Bean
  ReceiveProviderWebhookHandler receiveProviderWebhookHandler(
      PaymentProviderRegistry providerRegistry,
      PaymentSessionRepository sessionRepository,
      Clock clock) {
    return new ReceiveProviderWebhookHandler(providerRegistry, sessionRepository, clock);
  }

  @Bean
  ListQuarantinedPaymentsHandler listQuarantinedPaymentsHandler(
      PaymentSessionRepository sessionRepository) {
    return new ListQuarantinedPaymentsHandler(sessionRepository);
  }
}
