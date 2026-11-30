package ticketing.identity.modules.account.presentation.http.issueauthorizationlease;

import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record IssueAuthorizationLeaseRequest(
    @NotNull UUID userId, @NotNull UUID campaignId, String scope) {}
