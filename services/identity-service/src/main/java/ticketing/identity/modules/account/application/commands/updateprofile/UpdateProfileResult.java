package ticketing.identity.modules.account.application.commands.updateprofile;

import java.util.UUID;

public record UpdateProfileResult(UUID userId, String email, String displayName, long version) {}
