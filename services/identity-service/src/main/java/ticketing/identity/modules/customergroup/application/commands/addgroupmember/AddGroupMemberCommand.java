package ticketing.identity.modules.customergroup.application.commands.addgroupmember;

import java.util.UUID;

public record AddGroupMemberCommand(UUID groupId, UUID customerId) {}
