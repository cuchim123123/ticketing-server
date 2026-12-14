package ticketing.identity.modules.account.application.commands.suspenduser;

import java.util.UUID;

public record SuspendUserResult(UUID userId, String status, long eligibilityVersion) {}
