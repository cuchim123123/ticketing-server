package ticketing.identity.modules.customergroup.presentation.http.addgroupmember;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.customergroup.application.commands.addgroupmember.AddGroupMemberCommand;
import ticketing.identity.modules.customergroup.application.commands.addgroupmember.AddGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.addgroupmember.AddGroupMemberResult;

@RestController
public final class AddGroupMemberController {
  private final AddGroupMemberHandler handler;

  public AddGroupMemberController(AddGroupMemberHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @PutMapping("/api/v1/admin/customer-groups/{id}/members/{customerId}")
  public ResponseEntity<AddGroupMemberResponse> addMember(
      @PathVariable("id") UUID groupId, @PathVariable("customerId") UUID customerId) {
    AddGroupMemberResult result = handler.handle(new AddGroupMemberCommand(groupId, customerId));
    return ResponseEntity.ok(
        new AddGroupMemberResponse(result.groupId(), result.customerId(), result.joinedAt()));
  }
}
