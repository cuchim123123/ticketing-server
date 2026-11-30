package ticketing.identity.modules.customergroup.application.commands.removegroupmember;

import java.util.UUID;

public record RemoveGroupMemberResult(UUID groupId, UUID customerId, boolean removed) {}
