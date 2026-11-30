package ticketing.identity.modules.customergroup.presentation.http.listcustomergroups;

import java.util.List;
import ticketing.identity.modules.customergroup.application.models.CustomerGroupSummary;

public record ListCustomerGroupsResponse(List<CustomerGroupSummary> groups) {
  public ListCustomerGroupsResponse {
    groups = List.copyOf(groups);
  }
}
