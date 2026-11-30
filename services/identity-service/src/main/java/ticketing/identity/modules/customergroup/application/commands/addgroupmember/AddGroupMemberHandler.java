package ticketing.identity.modules.customergroup.application.commands.addgroupmember;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.identity.modules.customergroup.application.exceptions.CustomerGroupNotFoundException;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;

public final class AddGroupMemberHandler {
  private final CustomerGroupRepository groups;
  private final Clock clock;

  public AddGroupMemberHandler(CustomerGroupRepository groups, Clock clock) {
    this.groups = Objects.requireNonNull(groups, "groups must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public AddGroupMemberResult handle(AddGroupMemberCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    Objects.requireNonNull(command.customerId(), "customerId must not be null");
    GroupId groupId = new GroupId(command.groupId());
    CustomerGroup group =
        groups
            .findById(groupId)
            .orElseThrow(() -> new CustomerGroupNotFoundException(command.groupId()));
    group.ensureActive();
    Instant now = clock.instant();
    groups.addMembership(groupId, command.customerId(), now);
    return new AddGroupMemberResult(groupId.value(), command.customerId(), now);
  }
}
