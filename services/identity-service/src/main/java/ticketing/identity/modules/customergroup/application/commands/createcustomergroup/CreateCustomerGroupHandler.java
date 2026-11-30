package ticketing.identity.modules.customergroup.application.commands.createcustomergroup;

import java.time.Clock;
import java.util.Objects;
import ticketing.identity.modules.customergroup.application.exceptions.DuplicateCustomerGroupNameException;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;
import ticketing.identity.modules.customergroup.application.ports.outbound.GroupIdGenerator;
import ticketing.identity.modules.customergroup.domain.aggregates.CustomerGroup;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupName;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class CreateCustomerGroupHandler {
  private final CustomerGroupRepository groups;
  private final GroupIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CreateCustomerGroupHandler(
      CustomerGroupRepository groups,
      GroupIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.groups = Objects.requireNonNull(groups, "groups must not be null");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
  }

  public CreateCustomerGroupResult handle(CreateCustomerGroupCommand command) {
    Objects.requireNonNull(command, "command must not be null");
    GroupName name = new GroupName(command.name());
    return transactions.execute(
        () -> {
          if (groups.existsByName(name)) {
            throw new DuplicateCustomerGroupNameException(name.value());
          }
          CustomerGroup created =
              CustomerGroup.create(
                  new GroupId(idGenerator.nextId()), name, command.description(), clock.instant());
          CustomerGroup saved = groups.save(created);
          return new CreateCustomerGroupResult(
              saved.id().value(),
              saved.name().value(),
              saved.description(),
              saved.status().name(),
              saved.version());
        });
  }
}
