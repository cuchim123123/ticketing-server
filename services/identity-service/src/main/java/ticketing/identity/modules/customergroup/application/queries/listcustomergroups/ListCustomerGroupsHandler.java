package ticketing.identity.modules.customergroup.application.queries.listcustomergroups;

import java.util.Objects;
import ticketing.identity.modules.customergroup.application.ports.outbound.CustomerGroupReadPort;

public final class ListCustomerGroupsHandler {
  private final CustomerGroupReadPort groupReadPort;

  public ListCustomerGroupsHandler(CustomerGroupReadPort groupReadPort) {
    this.groupReadPort = Objects.requireNonNull(groupReadPort, "groupReadPort must not be null");
  }

  public ListCustomerGroupsResult handle(ListCustomerGroupsQuery query) {
    Objects.requireNonNull(query, "query must not be null");
    return new ListCustomerGroupsResult(groupReadPort.listAllSummaries());
  }
}
