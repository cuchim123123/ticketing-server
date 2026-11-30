package ticketing.identity.modules.account.infrastructure.persistence.postgres;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.transaction.annotation.Transactional;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.application.ports.outbound.UserRepository;
import ticketing.identity.modules.account.domain.aggregates.User;
import ticketing.identity.modules.account.domain.valueobjects.Email;
import ticketing.identity.modules.account.domain.valueobjects.PasswordHash;
import ticketing.identity.modules.account.domain.valueobjects.RoleCode;
import ticketing.identity.modules.account.domain.valueobjects.UserId;

public class JpaUserRepository implements UserRepository {
  private final SpringDataUserRepository userRepo;
  private final SpringDataRoleRepository roleRepo;
  private final SpringDataUserCredentialRepository credentialRepo;
  private final UserPersistenceMapper mapper;

  public JpaUserRepository(
      SpringDataUserRepository userRepo,
      SpringDataRoleRepository roleRepo,
      SpringDataUserCredentialRepository credentialRepo,
      UserPersistenceMapper mapper) {
    this.userRepo = Objects.requireNonNull(userRepo, "userRepo must not be null");
    this.roleRepo = Objects.requireNonNull(roleRepo, "roleRepo must not be null");
    this.credentialRepo = Objects.requireNonNull(credentialRepo, "credentialRepo must not be null");
    this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
  }

  @Override
  @Transactional(readOnly = true)
  public boolean existsByEmail(Email email) {
    return userRepo.existsByNormalizedEmail(email.value());
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<User> findById(UserId id) {
    return userRepo.findById(id.value()).map(mapper::toDomain);
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<User> findByEmail(Email email) {
    return userRepo.findByNormalizedEmail(email.value()).map(mapper::toDomain);
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<PasswordHash> findPasswordHashByUserId(UserId id) {
    return credentialRepo.findById(id.value()).map(row -> new PasswordHash(row.getPasswordHash()));
  }

  @Override
  @Transactional(readOnly = true)
  public List<User> findAll() {
    return userRepo.findAll().stream().map(mapper::toDomain).toList();
  }

  @Override
  @Transactional
  public void saveNewUser(User user, PasswordHash passwordHash) {
    Set<RoleJpaEntity> roleRows = resolveRoles(user.roles());
    userRepo.saveAndFlush(mapper.toNewEntity(user, roleRows));
    credentialRepo.saveAndFlush(
        new UserCredentialJpaEntity(user.id().value(), passwordHash.value(), user.createdAt()));
  }

  @Override
  @Transactional
  public User updateUser(User user) {
    UserJpaEntity entity =
        userRepo
            .findById(user.id().value())
            .orElseThrow(() -> new UserNotFoundException(user.id().value()));
    entity.setDisplayName(user.displayName().value());
    entity.setStatus(user.status().name());
    entity.setEligibilityVersion(user.eligibilityVersion());
    entity.setUpdatedAt(user.updatedAt());
    entity.replaceRoles(resolveRoles(user.roles()));
    UserJpaEntity saved = userRepo.saveAndFlush(entity);
    return mapper.toDomain(saved);
  }

  private Set<RoleJpaEntity> resolveRoles(Set<RoleCode> codes) {
    Set<String> names = codes.stream().map(RoleCode::name).collect(Collectors.toSet());
    List<RoleJpaEntity> found = roleRepo.findByCodeIn(names);
    if (found.size() != names.size()) {
      throw new IllegalStateException("One or more roles are missing from roles table: " + names);
    }
    return new HashSet<>(found);
  }
}
