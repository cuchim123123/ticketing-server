package ticketing.identity.modules.customergroup.application.ports.outbound;

import java.util.List;
import ticketing.identity.modules.customergroup.application.models.CustomerGroupSummary;

public interface CustomerGroupReadPort {
  List<CustomerGroupSummary> listAllSummaries();
}
