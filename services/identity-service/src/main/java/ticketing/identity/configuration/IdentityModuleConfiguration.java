package ticketing.identity.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ticketing.identity.modules.account.application.commands.assignrole.AssignRoleHandler;
import ticketing.identity.modules.account.application.commands.authenticateuser.AuthenticateUserHandler;
import ticketing.identity.modules.account.application.commands.refreshsession.RefreshSessionHandler;
import ticketing.identity.modules.account.application.commands.registeruser.RegisterUserHandler;
import ticketing.identity.modules.account.application.commands.removerole.RemoveRoleHandler;
import ticketing.identity.modules.account.application.commands.revokesession.RevokeSessionHandler;
import ticketing.identity.modules.account.application.commands.updateprofile.UpdateProfileHandler;
import ticketing.identity.modules.account.application.ports.outbound.AccessTokenIssuer;
import ticketing.identity.modules.account.application.ports.outbound.IdGenerator;
import ticketing.identity.modules.account.application.ports.outbound.IdentityOutboxPort;
import ticketing.identity.modules.account.application.ports.outbound.PasswordHasher;
import ticketing.identity.modules.account.application.ports.outbound.RefreshSessionStore;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.application.queries.getcurrentprofile.GetCurrentProfileHandler;
import ticketing.identity.modules.account.application.queries.listusers.ListUsersHandler;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaIdentityOutboxAdapter;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaRefreshSessionStore;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.JpaUserRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataIdentityOutboxRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataRefreshSessionRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataRoleRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataUserCredentialRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.SpringDataUserRepository;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.UserPersistenceMapper;
import ticketing.identity.modules.account.infrastructure.persistence.postgres.UuidGenerator;
import ticketing.identity.modules.account.infrastructure.security.BcryptPasswordHasher;
import ticketing.identity.modules.account.infrastructure.security.HmacJwtAccessTokenService;
import ticketing.identity.modules.customergroup.application.commands.addgroupmember.AddGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.createcustomergroup.CreateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.commands.removegroupmember.RemoveGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.updatecustomergroup.UpdateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.application.ports.outbound.GroupIdGenerator;
import ticketing.identity.modules.customergroup.application.queries.listcustomergroups.ListCustomerGroupsHandler;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.CustomerGroupPersistenceMapper;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.GroupUuidGenerator;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.JpaCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataCustomerGroupRepository;
import ticketing.identity.modules.customergroup.infrastructure.persistence.postgres.SpringDataMembershipOperations;

@Configuration
public class IdentityModuleConfiguration {

  @Bean
  Clock identityClock() {
    return Clock.systemUTC();
  }

  @Bean
  PasswordHasher passwordHasher() {
    return new BcryptPasswordHasher();
  }

  @Bean
  HmacJwtAccessTokenService hmacJwtAccessTokenService(
      SecurityProperties properties, ObjectMapper objectMapper) {
    return new HmacJwtAccessTokenService(
        properties.issuer(), properties.signingSecret(), properties.accessTokenTtl(), objectMapper);
  }

  @Bean
  UserRepository userRepository(
      SpringDataUserRepository userRepo,
      SpringDataRoleRepository roleRepo,
      SpringDataUserCredentialRepository credentialRepo) {
    return new JpaUserRepository(userRepo, roleRepo, credentialRepo, new UserPersistenceMapper());
  }

  @Bean
  RefreshSessionStore refreshSessionStore(
      SpringDataRefreshSessionRepository repository, SecurityProperties properties) {
    return new JpaRefreshSessionStore(repository, properties.refreshTokenTtl());
  }

  @Bean
  IdentityOutboxPort identityOutboxPort(SpringDataIdentityOutboxRepository repository) {
    return new JpaIdentityOutboxAdapter(repository);
  }

  @Bean
  IdGenerator accountIdGenerator() {
    return new UuidGenerator();
  }

  @Bean
  RegisterUserHandler registerUserHandler(
      UserRepository users,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      IdGenerator idGenerator,
      Clock clock) {
    return new RegisterUserHandler(
        users, passwordHasher, accessTokenIssuer, refreshSessions, idGenerator, clock);
  }

  @Bean
  AuthenticateUserHandler authenticateUserHandler(
      UserRepository users,
      PasswordHasher passwordHasher,
      AccessTokenIssuer accessTokenIssuer,
      RefreshSessionStore refreshSessions,
      Clock clock) {
    return new AuthenticateUserHandler(
        users, passwordHasher, accessTokenIssuer, refreshSessions, clock);
  }

  @Bean
  RefreshSessionHandler refreshSessionHandler(
      RefreshSessionStore refreshSessions,
      UserRepository users,
      AccessTokenIssuer accessTokenIssuer,
      Clock clock) {
    return new RefreshSessionHandler(refreshSessions, users, accessTokenIssuer, clock);
  }

  @Bean
  RevokeSessionHandler revokeSessionHandler(RefreshSessionStore refreshSessions, Clock clock) {
    return new RevokeSessionHandler(refreshSessions, clock);
  }

  @Bean
  GetCurrentProfileHandler getCurrentProfileHandler(UserRepository users) {
    return new GetCurrentProfileHandler(users);
  }

  @Bean
  UpdateProfileHandler updateProfileHandler(UserRepository users, Clock clock) {
    return new UpdateProfileHandler(users, clock);
  }

  @Bean
  ListUsersHandler listUsersHandler(UserRepository users) {
    return new ListUsersHandler(users);
  }

  @Bean
  AssignRoleHandler assignRoleHandler(
      UserRepository users, IdentityOutboxPort outbox, Clock clock) {
    return new AssignRoleHandler(users, outbox, clock);
  }

  @Bean
  RemoveRoleHandler removeRoleHandler(
      UserRepository users, IdentityOutboxPort outbox, Clock clock) {
    return new RemoveRoleHandler(users, outbox, clock);
  }

  @Bean
  CustomerGroupRepository customerGroupRepository(
      SpringDataCustomerGroupRepository groupRepo, SpringDataMembershipOperations membershipOps) {
    return new JpaCustomerGroupRepository(
        groupRepo, membershipOps, new CustomerGroupPersistenceMapper());
  }

  @Bean
  GroupIdGenerator groupIdGenerator() {
    return new GroupUuidGenerator();
  }

  @Bean
  CreateCustomerGroupHandler createCustomerGroupHandler(
      CustomerGroupRepository groups, GroupIdGenerator idGenerator, Clock clock) {
    return new CreateCustomerGroupHandler(groups, idGenerator, clock);
  }

  @Bean
  UpdateCustomerGroupHandler updateCustomerGroupHandler(
      CustomerGroupRepository groups, Clock clock) {
    return new UpdateCustomerGroupHandler(groups, clock);
  }

  @Bean
  ListCustomerGroupsHandler listCustomerGroupsHandler(CustomerGroupRepository groups) {
    return new ListCustomerGroupsHandler(groups);
  }

  @Bean
  AddGroupMemberHandler addGroupMemberHandler(CustomerGroupRepository groups, Clock clock) {
    return new AddGroupMemberHandler(groups, clock);
  }

  @Bean
  RemoveGroupMemberHandler removeGroupMemberHandler(CustomerGroupRepository groups, Clock clock) {
    return new RemoveGroupMemberHandler(groups, clock);
  }
}
