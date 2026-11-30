package ticketing.ticketing.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.closeperformancegate.ClosePerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.commands.issuetickets.IssueTicketsHandler;
import ticketing.ticketing.modules.ticket.application.commands.redeemticket.RedeemTicketHandler;
import ticketing.ticketing.modules.ticket.application.commands.registerperformancegate.RegisterPerformanceGateHandler;
import ticketing.ticketing.modules.ticket.application.ports.outbound.QrCredentialSignerPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketReadPort;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingIdGenerator;
import ticketing.ticketing.modules.ticket.application.ports.outbound.TicketingRepository;
import ticketing.ticketing.modules.ticket.application.queries.getticketcredential.GetTicketCredentialHandler;
import ticketing.ticketing.modules.ticket.application.queries.listcustomertickets.ListCustomerTicketsHandler;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.Es256QrCredentialSigner;
import ticketing.ticketing.modules.ticket.infrastructure.crypto.UuidTicketingIdGenerator;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.JpaTicketReadDao;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.JpaTicketingRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataBookingEntitlementRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataPerformanceGateRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketCheckInRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingInboxRepository;
import ticketing.ticketing.modules.ticket.infrastructure.persistence.postgres.SpringDataTicketingOutboxRepository;
import ticketing.ticketing.sharedkernel.transaction.TransactionRunner;

@Configuration
public class TicketingModuleConfiguration {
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
  TicketingIdGenerator ticketingIdGenerator() {
    return new UuidTicketingIdGenerator();
  }

  @Bean
  QrCredentialSignerPort qrCredentialSignerPort(ObjectMapper objectMapper) {
    return new Es256QrCredentialSigner("es256-ticket-key-v1", objectMapper);
  }

  @Bean
  TicketingRepository ticketingRepository(
      SpringDataPerformanceGateRepository gateRepo,
      SpringDataBookingEntitlementRepository entitlementRepo,
      SpringDataTicketRepository ticketRepo,
      SpringDataTicketCheckInRepository checkInRepo,
      SpringDataTicketingOutboxRepository outboxRepo,
      SpringDataTicketingInboxRepository inboxRepo) {
    return new JpaTicketingRepository(
        gateRepo, entitlementRepo, ticketRepo, checkInRepo, outboxRepo, inboxRepo);
  }

  @Bean
  TicketReadPort ticketReadPort(
      SpringDataTicketRepository ticketRepo,
      SpringDataBookingEntitlementRepository entitlementRepo) {
    return new JpaTicketReadDao(ticketRepo, entitlementRepo);
  }

  @Bean
  RegisterPerformanceGateHandler registerPerformanceGateHandler(
      TicketingRepository repository, TransactionRunner transactions, Clock clock) {
    return new RegisterPerformanceGateHandler(repository, transactions, clock);
  }

  @Bean
  ClosePerformanceGateHandler closePerformanceGateHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new ClosePerformanceGateHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  BlockBookingEntitlementHandler blockBookingEntitlementHandler(
      TicketingRepository repository,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new BlockBookingEntitlementHandler(repository, idGenerator, transactions, clock);
  }

  @Bean
  IssueTicketsHandler issueTicketsHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TicketingIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new IssueTicketsHandler(repository, signer, idGenerator, transactions, clock);
  }

  @Bean
  RedeemTicketHandler redeemTicketHandler(
      TicketingRepository repository,
      QrCredentialSignerPort signer,
      TransactionRunner transactions,
      Clock clock) {
    return new RedeemTicketHandler(repository, signer, transactions, clock);
  }

  @Bean
  GetTicketCredentialHandler getTicketCredentialHandler(TicketReadPort readPort) {
    return new GetTicketCredentialHandler(readPort);
  }

  @Bean
  ListCustomerTicketsHandler listCustomerTicketsHandler(TicketReadPort readPort) {
    return new ListCustomerTicketsHandler(readPort);
  }
}
