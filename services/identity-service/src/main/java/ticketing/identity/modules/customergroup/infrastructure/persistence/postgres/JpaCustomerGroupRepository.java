package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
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
  public boolean existsByName(GroupName name) {
    return groupRepo.existsByName(name.value());
  }

  @Override
  public Optional<CustomerGroup> findById(GroupId id) {
    return groupRepo.findById(id.value()).map(mapper::toDomain);
  }

  @Override
  public List<CustomerGroup> findAll() {
    return groupRepo.findAll().stream().map(mapper::toDomain).toList();
  }

  @Override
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
  public boolean addMembership(GroupId groupId, UUID customerId, Instant joinedAt) {
    if (membershipOps.countMembership(groupId.value(), customerId) > 0) {
      return false;
    }
    membershipOps.insertMembership(groupId.value(), customerId, joinedAt);
    membershipOps.incrementEligibilityVersion(customerId, joinedAt);
    Long version = membershipOps.findEligibilityVersion(customerId);
    long nextVersion = version == null ? 1L : version;
    String partitionKey = customerId.toString();
    long seq = membershipOps.allocateKafkaOutboxSequence(partitionKey, joinedAt);
    membershipOps.insertOutbox(
        GroupUuidGenerator.nextUuidV7(),
        "CustomerGroupMembership",
        customerId,
        nextVersion,
        "CustomerGroupMembershipChanged",
        partitionKey,
        seq,
        buildPayload(groupId.value(), customerId, "ADDED", nextVersion, joinedAt),
        joinedAt);
    return true;
  }

  @Override
  public boolean removeMembership(GroupId groupId, UUID customerId, Instant removedAt) {
    if (membershipOps.deleteMembership(groupId.value(), customerId) == 0) {
      return false;
    }
    membershipOps.incrementEligibilityVersion(customerId, removedAt);
    Long version = membershipOps.findEligibilityVersion(customerId);
    long nextVersion = version == null ? 1L : version;
    String partitionKey = customerId.toString();
    long seq = membershipOps.allocateKafkaOutboxSequence(partitionKey, removedAt);
    membershipOps.insertOutbox(
        GroupUuidGenerator.nextUuidV7(),
        "CustomerGroupMembership",
        customerId,
        nextVersion,
        "CustomerGroupMembershipChanged",
        partitionKey,
        seq,
        buildPayload(groupId.value(), customerId, "REMOVED", nextVersion, removedAt),
        removedAt);
    return true;
  }

  @Override
  public void onGroupArchived(GroupId groupId, Instant archivedAt) {
    List<String> memberIds = membershipOps.findMemberIdsByGroupId(groupId.value());
    for (String memberRaw : memberIds) {
      UUID customerId = UUID.fromString(memberRaw);
      membershipOps.incrementEligibilityVersion(customerId, archivedAt);
      Long version = membershipOps.findEligibilityVersion(customerId);
      long nextVersion = version == null ? 1L : version;
      String partitionKey = customerId.toString();
      long seq = membershipOps.allocateKafkaOutboxSequence(partitionKey, archivedAt);
      membershipOps.insertOutbox(
          GroupUuidGenerator.nextUuidV7(),
          "CustomerGroupMembership",
          customerId,
          nextVersion,
          "CustomerGroupMembershipChanged",
          partitionKey,
          seq,
          buildPayload(groupId.value(), customerId, "GROUP_ARCHIVED", nextVersion, archivedAt),
          archivedAt);
    }
    String groupKey = groupId.value().toString();
    long seq = membershipOps.allocateKafkaOutboxSequence(groupKey, archivedAt);
    membershipOps.insertOutbox(
        GroupUuidGenerator.nextUuidV7(),
        "CustomerGroup",
        groupId.value(),
        1L,
        "CustomerGroupArchived",
        groupKey,
        seq,
        "{\"eventType\":\"CustomerGroupArchived\",\"groupId\":\""
            + groupId.value()
            + "\",\"affectedMemberCount\":"
            + memberIds.size()
            + ",\"occurredAt\":\""
            + archivedAt
            + "\"}",
        archivedAt);
  }

  private static String buildPayload(
      UUID groupId, UUID customerId, String action, long eligibilityVersion, Instant occurredAt) {
    return "{\"eventType\":\"CustomerGroupMembershipChanged\",\"groupId\":\""
        + groupId
        + "\",\"customerId\":\""
        + customerId
        + "\",\"action\":\""
        + action
        + "\",\"eligibilityVersion\":"
        + eligibilityVersion
        + ",\"occurredAt\":\""
        + occurredAt
        + "\"}";
  }
}
