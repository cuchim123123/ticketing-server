package ticketing.identity.modules.customergroup.presentation.http.createcustomergroup;

import jakarta.validation.Valid;
import java.net.URI;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.customergroup.application.commands.createcustomergroup.CreateCustomerGroupCommand;
import ticketing.identity.modules.customergroup.application.commands.createcustomergroup.CreateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.commands.createcustomergroup.CreateCustomerGroupResult;

@RestController
public final class CreateCustomerGroupController {
  private final CreateCustomerGroupHandler handler;

  public CreateCustomerGroupController(CreateCustomerGroupHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PostMapping("/api/v1/admin/customer-groups")
  public ResponseEntity<CreateCustomerGroupResponse> create(
      @Valid @RequestBody CreateCustomerGroupRequest request) {
    CreateCustomerGroupResult result =
        handler.handle(new CreateCustomerGroupCommand(request.name(), request.description()));
    return ResponseEntity.created(URI.create("/api/v1/admin/customer-groups/" + result.groupId()))
        .body(
            new CreateCustomerGroupResponse(
                result.groupId(),
                result.name(),
                result.description(),
                result.status(),
                result.version()));
  }
}
