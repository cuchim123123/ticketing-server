package ticketing.identity.modules.customergroup.presentation.http.updatecustomergroup;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.customergroup.application.commands.updatecustomergroup.UpdateCustomerGroupCommand;
import ticketing.identity.modules.customergroup.application.commands.updatecustomergroup.UpdateCustomerGroupHandler;
import ticketing.identity.modules.customergroup.application.commands.updatecustomergroup.UpdateCustomerGroupResult;

@RestController
public final class UpdateCustomerGroupController {
  private final UpdateCustomerGroupHandler handler;

  public UpdateCustomerGroupController(UpdateCustomerGroupHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PatchMapping("/api/v1/admin/customer-groups/{id}")
  public ResponseEntity<UpdateCustomerGroupResponse> update(
      @PathVariable("id") UUID groupId, @Valid @RequestBody UpdateCustomerGroupRequest request) {
    UpdateCustomerGroupResult result =
        handler.handle(
            new UpdateCustomerGroupCommand(
                groupId, request.name(), request.description(), request.status()));
    return ResponseEntity.ok(
        new UpdateCustomerGroupResponse(
            result.groupId(),
            result.name(),
            result.description(),
            result.status(),
            result.version()));
  }
}
