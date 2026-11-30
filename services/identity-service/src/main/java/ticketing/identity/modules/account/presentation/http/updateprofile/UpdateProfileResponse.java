package ticketing.identity.modules.account.presentation.http.updateprofile;

import java.util.UUID;

public record UpdateProfileResponse(UUID userId, String email, String displayName, long version) {}
