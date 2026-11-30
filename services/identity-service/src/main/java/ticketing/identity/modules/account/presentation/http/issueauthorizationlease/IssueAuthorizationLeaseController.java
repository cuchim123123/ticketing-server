package ticketing.identity.modules.account.presentation.http.issueauthorizationlease;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseCommand;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseHandler;
import ticketing.identity.modules.account.application.commands.issueauthorizationlease.IssueAuthorizationLeaseResult;

@RestController
public final class IssueAuthorizationLeaseController {
  private final IssueAuthorizationLeaseHandler handler;

  public IssueAuthorizationLeaseController(IssueAuthorizationLeaseHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/authorization-leases")
  public IssueAuthorizationLeaseResponse issue(
      @Valid @RequestBody IssueAuthorizationLeaseRequest request) {
    IssueAuthorizationLeaseResult result =
        handler.handle(
            new IssueAuthorizationLeaseCommand(
                request.userId(), request.campaignId(), request.scope()));
    return new IssueAuthorizationLeaseResponse(
        result.leaseToken(),
        result.keyId(),
        result.eligibilityVersion(),
        result.groupIds(),
        result.issuedAt(),
        result.expiresAt());
  }
}
