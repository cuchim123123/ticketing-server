package ticketing.identity.modules.customergroup.infrastructure.persistence.postgres;

import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupStatus;

public final class CustomerGroupPersistenceMapper {
  public CustomerGroup toDomain(CustomerGroupJpaEntity row) {
    return CustomerGroup.reconstitute(
        new GroupId(row.getId()),
        new GroupName(row.getName()),
        row.getDescription(),
        GroupStatus.valueOf(row.getStatus()),
        row.getVersion(),
        row.getCreatedAt(),
        row.getUpdatedAt());
  }

  public CustomerGroupJpaEntity toNewEntity(CustomerGroup group) {
    return new CustomerGroupJpaEntity(
        group.id().value(),
        group.name().value(),
        group.description(),
        group.status().name(),
        group.version(),
        group.createdAt(),
        group.updatedAt());
  }
}
