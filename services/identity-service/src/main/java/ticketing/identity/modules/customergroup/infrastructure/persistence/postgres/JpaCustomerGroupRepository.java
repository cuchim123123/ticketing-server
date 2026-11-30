package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.transaction.annotation.Transactional;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;

public class JpaCustomerGroupRepository implements CustomerGroupRepository {
  private final SpringDataCustomerGroupRepository groupRepo;
  private final SpringDataMembershipOperations membershipOps;
  private final CustomerGroupPersistenceMapper mapper;

  public JpaCustomerGroupRepository(
      SpringDataCustomerGroupRepository groupRepo,
      SpringDataMembershipOperations membershipOps,
      CustomerGroupPersistenceMapper mapper) {
    this.groupRepo = Objects.requireNonNull(groupRepo, "groupRepo must not be null");
    this.membershipOps = Objects.requireNonNull(membershipOps, "membershipOps must not be null");
    this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
  }

  @Override
  @Transactional(readOnly = true)
  public boolean existsByName(GroupName name) {
    return groupRepo.existsByName(name.value());
  }

  @Override
  @Transactional(readOnly = true)
  public Optional<CustomerGroup> findById(GroupId id) {
    return groupRepo.findById(id.value()).map(mapper::toDomain);
  }

  @Override
  @Transactional(readOnly = true)
  public List<CustomerGroup> findAll() {
    return groupRepo.findAll().stream().map(mapper::toDomain).toList();
  }

  @Override
  @Transactional
  public CustomerGroup save(CustomerGroup group) {
    Optional<CustomerGroupJpaEntity> existing = groupRepo.findById(group.id().value());
    CustomerGroupJpaEntity row;
    if (existing.isPresent()) {
      row = existing.get();
      row.setName(group.name().value());
      row.setDescription(group.description());
      row.setStatus(group.status().name());
      row.setUpdatedAt(group.updatedAt());
    } else {
      row = mapper.toNewEntity(group);
    }
    return mapper.toDomain(groupRepo.saveAndFlush(row));
  }

  @Override
  @Transactional
  public boolean addMembership(GroupId groupId, UUID customerId, Instant joinedAt) {
    if (membershipOps.countMembership(groupId.value(), customerId) > 0) {
      return false;
    }
    membershipOps.insertMembership(groupId.value(), customerId, joinedAt);
    membershipOps.incrementEligibilityVersion(customerId, joinedAt);
    Long version = membershipOps.findEligibilityVersion(customerId);
    long nextVersion = version == null ? 1L : version;
    membershipOps.insertMembershipOutbox(
        UUID.randomUUID(),
        customerId,
        nextVersion,
        buildPayload(groupId.value(), customerId, "ADDED", nextVersion),
        joinedAt);
    return true;
  }

  @Override
  @Transactional
  public boolean removeMembership(GroupId groupId, UUID customerId, Instant removedAt) {
    if (membershipOps.deleteMembership(groupId.value(), customerId) == 0) {
      return false;
    }
    membershipOps.incrementEligibilityVersion(customerId, removedAt);
    Long version = membershipOps.findEligibilityVersion(customerId);
    long nextVersion = version == null ? 1L : version;
    membershipOps.insertMembershipOutbox(
        UUID.randomUUID(),
        customerId,
        nextVersion,
        buildPayload(groupId.value(), customerId, "REMOVED", nextVersion),
        removedAt);
    return true;
  }

  private static String buildPayload(
      UUID groupId, UUID customerId, String action, long eligibilityVersion) {
    return "{\"groupId\":\""
        + groupId
        + "\",\"customerId\":\""
        + customerId
        + "\",\"action\":\""
        + action
        + "\",\"eligibilityVersion\":"
        + eligibilityVersion
        + "}";
  }
}
