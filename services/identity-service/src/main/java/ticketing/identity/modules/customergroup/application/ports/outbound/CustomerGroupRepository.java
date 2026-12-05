package ticketing.identity.modules.customergroup.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;

public interface CustomerGroupRepository {
  boolean existsByName(GroupName name);

  Optional<CustomerGroup> findById(GroupId id);

  List<CustomerGroup> findAll();

  CustomerGroup save(CustomerGroup group);

  boolean addMembership(GroupId groupId, UUID customerId, Instant joinedAt);

  boolean removeMembership(GroupId groupId, UUID customerId, Instant removedAt);

  default void onGroupArchived(GroupId groupId, Instant archivedAt) {}
}
