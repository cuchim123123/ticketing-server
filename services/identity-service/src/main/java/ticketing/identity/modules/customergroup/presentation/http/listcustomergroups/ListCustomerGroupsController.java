package ticketing.identity.modules.customergroup.presentation.http.listcustomergroups;

import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.customergroup.application.queries.listcustomergroups.ListCustomerGroupsHandler;
import ticketing.identity.modules.customergroup.application.queries.listcustomergroups.ListCustomerGroupsQuery;
import ticketing.identity.modules.customergroup.application.queries.listcustomergroups.ListCustomerGroupsResult;

@RestController
public final class ListCustomerGroupsController {
  private final ListCustomerGroupsHandler handler;

  public ListCustomerGroupsController(ListCustomerGroupsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @GetMapping("/api/v1/admin/customer-groups")
  public ResponseEntity<ListCustomerGroupsResponse> list() {
    ListCustomerGroupsResult result = handler.handle(new ListCustomerGroupsQuery());
    return ResponseEntity.ok(new ListCustomerGroupsResponse(result.groups()));
  }
}
