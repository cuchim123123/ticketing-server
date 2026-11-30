package ticketing.identity.modules.customergroup.application.queries.listcustomergroups;

import java.util.List;
import java.util.Objects;
import ticketing.identity.modules.customergroup.application.models.CustomerGroupSummary;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupRepository;

public final class ListCustomerGroupsHandler {
  private final CustomerGroupRepository groups;

  public ListCustomerGroupsHandler(CustomerGroupRepository groups) {
    this.groups = Objects.requireNonNull(groups, "groups must not be null");
  }

  public ListCustomerGroupsResult handle(ListCustomerGroupsQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    List<CustomerGroupSummary> items =
        groups.findAll().stream()
            .map(
                group ->
                    new CustomerGroupSummary(
                        group.id().value(),
                        group.name().value(),
                        group.description(),
                        group.status().name(),
                        group.version()))
            .toList();
    return new ListCustomerGroupsResult(items);
  }
}
