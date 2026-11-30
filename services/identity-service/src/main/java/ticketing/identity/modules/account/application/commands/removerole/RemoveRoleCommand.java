package ticketing.identity.modules.account.application.commands.removerole;

import java.util.UUID;

public record RemoveRoleCommand(UUID userId, String roleCode) {}
