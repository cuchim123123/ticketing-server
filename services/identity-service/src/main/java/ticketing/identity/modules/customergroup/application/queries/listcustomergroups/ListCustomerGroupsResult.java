package ticketing.identity.modules.customergroup.application.queries.listcustomergroups;

import java.util.List;
import ticketing.identity.modules.customergroup.application.models.CustomerGroupSummary;

public record ListCustomerGroupsResult(List<CustomerGroupSummary> groups) {
  public ListCustomerGroupsResult {
    groups = List.copyOf(groups);
  }
}
