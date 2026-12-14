package ticketing.identity.modules.account.presentation.http.suspenduser;

import java.util.UUID;

public record SuspendUserResponse(UUID userId, String status, long eligibilityVersion) {}
