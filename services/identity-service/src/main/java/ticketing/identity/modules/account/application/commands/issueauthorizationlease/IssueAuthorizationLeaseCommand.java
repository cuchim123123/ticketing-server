package ticketing.identity.modules.account.application.commands.issueauthorizationlease;

import java.util.UUID;

public record IssueAuthorizationLeaseCommand(UUID userId, UUID campaignId, String scope) {}
