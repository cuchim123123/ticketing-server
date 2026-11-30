package ticketing.identity.modules.customergroup.presentation.http.removegroupmember;

import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.customergroup.application.commands.removegroupmember.RemoveGroupMemberCommand;
import ticketing.identity.modules.customergroup.application.commands.removegroupmember.RemoveGroupMemberHandler;
import ticketing.identity.modules.customergroup.application.commands.removegroupmember.RemoveGroupMemberResult;

@RestController
public final class RemoveGroupMemberController {
  private final RemoveGroupMemberHandler handler;

  public RemoveGroupMemberController(RemoveGroupMemberHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
  }

  @DeleteMapping("/api/v1/admin/customer-groups/{id}/members/{customerId}")
  public ResponseEntity<RemoveGroupMemberResponse> removeMember(
      @PathVariable("id") UUID groupId, @PathVariable("customerId") UUID customerId) {
    RemoveGroupMemberResult result =
        handler.handle(new RemoveGroupMemberCommand(groupId, customerId));
    return ResponseEntity.ok(
        new RemoveGroupMemberResponse(result.groupId(), result.customerId(), result.removed()));
  }
}
