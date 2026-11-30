package ticketing.identity.modules.customergroup.application.commands.removegroupmember;

import java.time.Clock;
import java.util.Objects;
import ticketing.identity.modules.customergroup.application.exceptions.CustomerGroupNotFoundException;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class RemoveGroupMemberHandler {
  private final CustomerGroupRepository groups;
  private final TransactionRunner transactions;
  private final Clock clock;

  public RemoveGroupMemberHandler(
      CustomerGroupRepository groups, TransactionRunner transactions, Clock clock) {
    this.groups = Objects.requireNonNull(groups, "groups must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public RemoveGroupMemberResult handle(RemoveGroupMemberCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    Objects.requireNonNull(command.customerId(), "customerId must not be null");
    GroupId groupId = new GroupId(command.groupId());
    return transactions.execute(
        () -> {
          if (groups.findById(groupId).isEmpty()) {
            throw new CustomerGroupNotFoundException(command.groupId());
          }
          boolean removed = groups.removeMembership(groupId, command.customerId(), clock.instant());
          return new RemoveGroupMemberResult(groupId.value(), command.customerId(), removed);
        });
  }
}
