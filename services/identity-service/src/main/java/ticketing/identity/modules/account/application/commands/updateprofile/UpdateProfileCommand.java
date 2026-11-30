package ticketing.identity.modules.account.application.commands.updateprofile;

import java.util.UUID;

public record UpdateProfileCommand(UUID userId, String displayName) {}
