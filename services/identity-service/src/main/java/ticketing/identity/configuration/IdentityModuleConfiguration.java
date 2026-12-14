package ticketing.identity.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleHandler;
import ticketing.identity.modules.account.application.commands.authenticateuser.AuthenticateUserHandler;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseHandler;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionHandler;
import ticketing.identity.modules.account.application.commands.registeruser.RegisterUserHandler;
import ticketing.identity.modules.account.application.commands.removerole.RemoveRoleHandler;
import ticketing.identity.modules.account.application.commands.revokesession.RevokeSessionHandler;
import ticketing.identity.modules.account.application.commands.suspenduser.SuspendUserHandler;
import ticketing.identity.modules.account.application.commands.updateprofile.UpdateProfileHandler;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.AccountReadPort;
import ticketing.identity.modules.account.application.ports.outbound.AuthorizationLeaseIssuer;
import ticketing.identity.modules.account.application.ports.outbound.IdGenerator;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.JwksProvider;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileHandler;
import ticketing.identity.modules.account.application.queries.getjwks.GetJwksHandler;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersHandler;
import ticketing.identity.modules.account.infrastructure.grpc.IdentityGrpcServer;
import ticketing.identity.modules.account.infrastructure.messaging.IdentityOutboxRelayWorker;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaAccountReadDao;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaIdentityOutboxAdapter;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaRefreshSessionStore;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaUserRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataAccountReadOperations;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxCursorRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityKafkaOutboxRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentitySchedulerLeaseRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataRefreshSessionRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataRoleRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataUserCredentialRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataUserRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.UserPersistenceMapper;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.UuidGenerator;
import ticketing.identity.modules.account.infrastructure.security.BcryptPasswordHasher;
import ticketing.identity.modules.account.infrastructure.security.RsaJwtAccessTokenService;
import ticketing.identity.modules.customergroup.application.commands.addgroupmember.AddGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.createcustomergroup.CreateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.commands.removegroupmember.RemoveGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.updatecustomergroup.UpdateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupReadPort;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.application.ports.outbound.GroupIdGenerator;
import ticketing.identity.modules.customergroup.application.queries.listcustomergroups.ListCustomerGroupsHandler;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.CustomerGroupPersistenceMapper;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.GroupUuidGenerator;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.JpaCustomerGroupReadDao;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.JpaCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataCustomerGroupReadOperations;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataMembershipOperations;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

@Configuration
public class IdentityModuleConfiguration {

  @Bean
  Clock identityClock() {
    return Clock.systemUTC();
  }

  @Bean
  TransactionRunner transactionRunner(PlatformTransactionManager transactionManager) {
    return new SpringTransactionRunner(transactionManager);
  }

  @Bean
  PasswordHasher passwordHasher() {
    return new BcryptPasswordHasher();
  }

  @Bean
  RsaJwtAccessTokenService rsaJwtAccessTokenService(
      SecurityProperties properties, ObjectMapper objectMapper, Environment environment) {
    boolean allowEphemeral =
        properties.isAllowEphemeralKeyGeneration()
            || environment.acceptsProfiles(Profiles.of("test"));
    return new RsaJwtAccessTokenService(
        properties.issuer(),
        properties.audience(),
        properties.keyId(),
        properties.privateKeyPem(),
        properties.verificationPublicKeysPem(),
        allowEphemeral,
        properties.accessTokenTtl(),
        properties.authorizationLeaseTtl(),
        objectMapper);
  }

  @Bean
  UserRepository userRepository(
      SpringDataUserRepository userRepo,
      SpringDataRoleRepository roleRepo,
      SpringDataUserCredentialRepository credentialRepo) {
    return new JpaUserRepository(userRepo, roleRepo, credentialRepo, new UserPersistenceMapper());
  }

  @Bean
  AccountReadPort accountReadPort(SpringDataAccountReadOperations readOps) {
    return new JpaAccountReadDao(readOps);
  }

  @Bean
  RefreshSessionStore refreshSessionStore(
      SpringDataRefreshSessionRepository repository, SecurityProperties properties) {
    return new JpaRefreshSessionStore(repository, properties.refreshTokenTtl());
  }

  @Bean
  IdentityOutboxPort identityOutboxPort(
      SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository,
      IdentityInfrastructureProperties props,
      Clock clock,
      MeterRegistry meterRegistry) {
    Gauge.builder(
            "ticketing_outbox_oldest_unpublished_seconds",
            kafkaOutboxRepository,
            repo -> {
              if (!props.effectiveKafkaRelayEnabled()) {
                return 0.0;
              }
              Instant oldest = repo.findOldestUnpublishedOccurredAt();
              if (oldest == null) {
                return 0.0;
              }
              return Math.max(0.0, Duration.between(oldest, clock.instant()).toSeconds());
            })
        .register(meterRegistry);
    return new JpaIdentityOutboxAdapter(kafkaOutboxRepository, kafkaCursorRepository);
  }

  @Bean
  IdGenerator accountIdGenerator() {
    return new UuidGenerator();
  }

  @Bean
  GetJwksHandler getJwksHandler(JwksProvider jwksProvider) {
    return new GetJwksHandler(jwksProvider);
  }

  @Bean
  IssueAuthorizationLeaseHandler issueAuthorizationLeaseHandler(
      AccountReadPort accountReadPort, AuthorizationLeaseIssuer leaseIssuer, Clock clock) {
    return new IssueAuthorizationLeaseHandler(accountReadPort, leaseIssuer, clock);
  }

  @Bean
  RegisterUserHandler registerUserHandler(
      UserRepository users,
      IdentityOutboxPort outbox,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      IdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new RegisterUserHandler(
        users,
        outbox,
        passwordHasher,
        accessTokenIssuer,
        refreshSessions,
        idGenerator,
        transactions,
        clock);
  }

  @Bean
  AuthenticateUserHandler authenticateUserHandler(
      UserRepository users,
      AccountReadPort accountReadPort,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      TransactionRunner transactions,
      Clock clock) {
    return new AuthenticateUserHandler(
        users,
        accountReadPort,
        passwordHasher,
        accessTokenIssuer,
        refreshSessions,
        transactions,
        clock);
  }

  @Bean
  RefreshSessionHandler refreshSessionHandler(
      RefreshSessionStore refreshSessions,
      UserRepository users,
      AccountReadPort accountReadPort,
      AccessTokenIssuer accessTokenIssuer,
      TransactionRunner transactions,
      Clock clock) {
    return new RefreshSessionHandler(
        refreshSessions, users, accountReadPort, accessTokenIssuer, transactions, clock);
  }

  @Bean
  RevokeSessionHandler revokeSessionHandler(
      RefreshSessionStore refreshSessions, TransactionRunner transactions, Clock clock) {
    return new RevokeSessionHandler(refreshSessions, transactions, clock);
  }

  @Bean
  GetCurrentProfileHandler getCurrentProfileHandler(AccountReadPort accountReadPort) {
    return new GetCurrentProfileHandler(accountReadPort);
  }

  @Bean
  UpdateProfileHandler updateProfileHandler(
      UserRepository users, TransactionRunner transactions, Clock clock) {
    return new UpdateProfileHandler(users, transactions, clock);
  }

  @Bean
  ListUsersHandler listUsersHandler(AccountReadPort accountReadPort) {
    return new ListUsersHandler(accountReadPort);
  }

  @Bean
  AssignRoleHandler assignRoleHandler(
      UserRepository users,
      IdentityOutboxPort outbox,
      TransactionRunner transactions,
      Clock clock) {
    return new AssignRoleHandler(users, outbox, transactions, clock);
  }

  @Bean
  RemoveRoleHandler removeRoleHandler(
      UserRepository users,
      IdentityOutboxPort outbox,
      TransactionRunner transactions,
      Clock clock) {
    return new RemoveRoleHandler(users, outbox, transactions, clock);
  }

  @Bean
  SuspendUserHandler suspendUserHandler(
      UserRepository users,
      RefreshSessionStore refreshSessions,
      IdentityOutboxPort outbox,
      TransactionRunner transactions,
      Clock clock) {
    return new SuspendUserHandler(users, refreshSessions, outbox, transactions, clock);
  }

  @Bean
  CustomerGroupRepository customerGroupRepository(
      SpringDataCustomerGroupRepository groupRepo, SpringDataMembershipOperations membershipOps) {
    return new JpaCustomerGroupRepository(
        groupRepo, membershipOps, new CustomerGroupPersistenceMapper());
  }

  @Bean
  CustomerGroupReadPort customerGroupReadPort(SpringDataCustomerGroupReadOperations readOps) {
    return new JpaCustomerGroupReadDao(readOps);
  }

  @Bean
  GroupIdGenerator groupIdGenerator() {
    return new GroupUuidGenerator();
  }

  @Bean
  CreateCustomerGroupHandler createCustomerGroupHandler(
      CustomerGroupRepository groups,
      GroupIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    return new CreateCustomerGroupHandler(groups, idGenerator, transactions, clock);
  }

  @Bean
  UpdateCustomerGroupHandler updateCustomerGroupHandler(
      CustomerGroupRepository groups, TransactionRunner transactions, Clock clock) {
    return new UpdateCustomerGroupHandler(groups, transactions, clock);
  }

  @Bean
  ListCustomerGroupsHandler listCustomerGroupsHandler(CustomerGroupReadPort groupReadPort) {
    return new ListCustomerGroupsHandler(groupReadPort);
  }

  @Bean
  AddGroupMemberHandler addGroupMemberHandler(
      CustomerGroupRepository groups, TransactionRunner transactions, Clock clock) {
    return new AddGroupMemberHandler(groups, transactions, clock);
  }

  @Bean
  RemoveGroupMemberHandler removeGroupMemberHandler(
      CustomerGroupRepository groups, TransactionRunner transactions, Clock clock) {
    return new RemoveGroupMemberHandler(groups, transactions, clock);
  }

  @Bean
  @Profile("!test")
  KafkaTemplate<String, String> identityKafkaTemplate(IdentityInfrastructureProperties props) {
    Map<String, Object> config = new LinkedHashMap<>();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafkaBootstrapServers());
    config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
    config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
    config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10_000);
    return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
  }

  @Bean
  @Profile("!test")
  IdentityGrpcServer identityGrpcServer(
      IdentityInfrastructureProperties props,
      AccountReadPort accountReadPort,
      IssueAuthorizationLeaseHandler leaseHandler,
      CustomerGroupReadPort customerGroupReadPort) {
    return new IdentityGrpcServer(
        props.effectiveGrpcBindAddress(),
        props.effectiveGrpcPort(),
        props.effectiveGrpcInternalAuthToken(),
        accountReadPort,
        leaseHandler,
        requestedIds -> {
          var activeIds =
              customerGroupReadPort.listAllSummaries().stream()
                  .filter(g -> "ACTIVE".equalsIgnoreCase(g.status()))
                  .map(g -> g.groupId())
                  .collect(java.util.stream.Collectors.toSet());
          return requestedIds.stream().filter(id -> !activeIds.contains(id)).toList();
        });
  }

  @Bean
  @Profile("!test")
  IdentityOutboxRelayWorker identityOutboxRelayWorker(
      IdentityInfrastructureProperties props,
      SpringDataIdentityKafkaOutboxRepository kafkaOutboxRepository,
      SpringDataIdentityKafkaOutboxCursorRepository kafkaCursorRepository,
      SpringDataIdentitySchedulerLeaseRepository leaseRepository,
      TransactionRunner transactions,
      KafkaTemplate<String, String> kafkaTemplate,
      ObjectMapper objectMapper,
      Clock clock) {
    return new IdentityOutboxRelayWorker(
        props.workersEnabled(),
        props.effectiveKafkaRelayEnabled(),
        kafkaOutboxRepository,
        kafkaCursorRepository,
        leaseRepository,
        transactions,
        kafkaTemplate,
        objectMapper,
        clock,
        props.eventsTopic());
  }
}
