package ticketing.identity.modules.customergroup.application.commands.updatecustomergroup;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.identity.modules.customergroup.application.exceptions.CustomerGroupNotFoundException;
import ticketing.identity.modules.customergroup.application.exceptions.DuplicateCustomerGroupNameException;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.exceptions.CustomerGroupDomainException;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupStatus;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class UpdateCustomerGroupHandler {
  private final CustomerGroupRepository groups;
  private final TransactionRunner transactions;
  private final Clock clock;

  public UpdateCustomerGroupHandler(
      CustomerGroupRepository groups, TransactionRunner transactions, Clock clock) {
    this.groups = Objects.requireNonNull(groups, "groups must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public UpdateCustomerGroupResult handle(UpdateCustomerGroupCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    GroupName newName = command.name() == null ? null : new GroupName(command.name());
    GroupStatus newStatus = command.status() == null ? null : parseStatus(command.status());
    return transactions.execute(
        () -> {
          CustomerGroup group =
              groups
                  .findById(new GroupId(command.groupId()))
                  .orElseThrow(() -> new CustomerGroupNotFoundException(command.groupId()));
          if (newName != null && !newName.equals(group.name()) && groups.existsByName(newName)) {
            throw new DuplicateCustomerGroupNameException(newName.value());
          }
          GroupStatus priorStatus = group.status();
          java.time.Instant now = clock.instant();
          group.update(newName, command.description(), newStatus, now);
          CustomerGroup saved = groups.save(group);
          if (priorStatus != GroupStatus.ARCHIVED && saved.status() == GroupStatus.ARCHIVED) {
            groups.onGroupArchived(saved.id(), now);
          }
          return new UpdateCustomerGroupResult(
              saved.id().value(),
              saved.name().value(),
              saved.description(),
              saved.status().name(),
              saved.version());
        });
  }

  private static GroupStatus parseStatus(String raw) {
    try {
      return GroupStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new CustomerGroupDomainException("Unknown group status: " + raw);
    }
  }
}
