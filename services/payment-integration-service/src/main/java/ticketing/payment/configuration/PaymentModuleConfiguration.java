package ticketing.payment.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.initiateattempt.InitiateAttemptHandler;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.receiveproviderwebhook.ReceiveProviderWebhookHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentIdGenerator;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentProviderRegistry;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.application.queries.getpaymentsessionbybooking.GetPaymentSessionByBookingHandler;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersHandler;
import ticketing.payment.modules.payment.application.queries.listquarantinedpayments.ListQuarantinedPaymentsHandler;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentReadDao;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataClosureTombstoneRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentQuarantineRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataRefundOperationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataReleaseAuthorizationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataWebhookInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.UuidPaymentIdGenerator;
import ticketing.payment.modules.payment.infrastructure.providers.ConfiguredPaymentProviderRegistry;
import ticketing.payment.modules.payment.infrastructure.providers.StripePaymentProviderAdapter;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

@Configuration
public class PaymentModuleConfiguration {
  @Bean
  Clock systemClock() {
    return Clock.systemUTC();
  }

  @Bean
  TransactionRunner transactionRunner(PlatformTransactionManager transactionManager) {
    return new SpringTransactionRunner(transactionManager);
  }

  @Bean
  RsaJwtVerifier rsaJwtVerifier(SecurityProperties props, ObjectMapper objectMapper) {
    return new RsaJwtVerifier(
        props.issuer(), props.audience(), props.publicKeyPem(), props.jwksUri(), objectMapper);
  }

  @Bean
  BearerTokenFilter bearerTokenFilter(RsaJwtVerifier jwtVerifier, Clock clock) {
    return new BearerTokenFilter(jwtVerifier, clock);
  }

  @Bean
  PaymentIdGenerator paymentIdGenerator() {
    return new UuidPaymentIdGenerator();
  }

  @Bean
  PaymentProviderRegistry paymentProviderRegistry(
      List<PaymentProviderPort> providerAdapters,
      StripeProviderProperties stripeProps,
      ObjectMapper objectMapper) {
    List<PaymentProviderPort> all = new ArrayList<>(providerAdapters);
    if (stripeProps.isConfigured()) {
      all.add(
          new StripePaymentProviderAdapter(
              stripeProps.secretKey(),
              stripeProps.webhookSigningSecret(),
              stripeProps.effectiveApiBaseUrl(),
              stripeProps.egressGatewayUrl(),
              stripeProps.effectiveToleranceSeconds(),
              objectMapper));
    }
    return new ConfiguredPaymentProviderRegistry(all);
  }

  @Bean
  PaymentSessionRepository paymentSessionRepository(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataClosureTombstoneRepository tombstoneRepository,
      SpringDataWebhookInboxRepository webhookInboxRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository,
      SpringDataRefundOperationRepository refundRepository,
      SpringDataReleaseAuthorizationRepository releaseAuthorizationRepository,
      Clock clock) {
    return new JpaPaymentSessionRepository(
        sessionRepository,
        attemptRepository,
        tombstoneRepository,
        webhookInboxRepository,
        quarantineRepository,
        refundRepository,
        releaseAuthorizationRepository,
        clock);
  }

  @Bean
  PaymentReadPort paymentReadPort(
      SpringDataPaymentSessionRepository sessionRepository,
      SpringDataPaymentAttemptRepository attemptRepository,
      SpringDataPaymentQuarantineRepository quarantineRepository) {
    return new JpaPaymentReadDao(sessionRepository, attemptRepository, quarantineRepository);
  }

  @Bean
  ListPaymentProvidersHandler listPaymentProvidersHandler(
      PaymentProviderRegistry providerRegistry) {
    return new ListPaymentProvidersHandler(providerRegistry);
  }

  @Bean
  GetPaymentSessionByBookingHandler getPaymentSessionByBookingHandler(PaymentReadPort readPort) {
    return new GetPaymentSessionByBookingHandler(readPort);
  }

  @Bean
  CloseInitiationGateHandler closeInitiationGateHandler(
      PaymentSessionRepository sessionRepository, TransactionRunner transactions, Clock clock) {
    return new CloseInitiationGateHandler(sessionRepository, transactions, clock);
  }

  @Bean
  ReceiveProviderWebhookHandler receiveProviderWebhookHandler(
      PaymentProviderRegistry providerRegistry,
      PaymentSessionRepository sessionRepository,
      TransactionRunner transactions,
      Clock clock) {
    return new ReceiveProviderWebhookHandler(
        providerRegistry, sessionRepository, transactions, clock);
  }

  @Bean
  ListQuarantinedPaymentsHandler listQuarantinedPaymentsHandler(PaymentReadPort readPort) {
    return new ListQuarantinedPaymentsHandler(readPort);
  }

  @Bean
  PrepareSessionHandler prepareSessionHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new PrepareSessionHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  InitiateAttemptHandler initiateAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new InitiateAttemptHandler(
        repository, providerRegistry, idGenerator, transactions, clock);
  }

  @Bean
  ReconcileAttemptHandler reconcileAttemptHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      TransactionRunner transactions,
      Clock clock) {
    return new ReconcileAttemptHandler(repository, providerRegistry, transactions, clock);
  }

  @Bean
  AuthorizeSafeReleaseHandler authorizeSafeReleaseHandler(
      PaymentSessionRepository repository,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new AuthorizeSafeReleaseHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  RequestRefundHandler requestRefundHandler(
      PaymentSessionRepository repository,
      PaymentProviderRegistry providerRegistry,
      PaymentIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new RequestRefundHandler(repository, providerRegistry, idGenerator, transactions, clock);
  }
}
