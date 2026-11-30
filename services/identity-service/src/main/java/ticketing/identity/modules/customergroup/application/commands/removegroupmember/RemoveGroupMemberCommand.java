package ticketing.identity.modules.customergroup.application.commands.removegroupmember;

import java.util.UUID;

public record RemoveGroupMemberCommand(UUID groupId, UUID customerId) {}
