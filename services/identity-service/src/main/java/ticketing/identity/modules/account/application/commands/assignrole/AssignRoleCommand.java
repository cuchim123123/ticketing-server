package ticketing.identity.modules.account.application.commands.assignrole;

import java.util.UUID;

public record AssignRoleCommand(UUID userId, String roleCode) {}
