package ticketing.identity.modules.customergroup.application.commands.addgroupmember;

import java.time.Instant;
import java.util.UUID;

public record AddGroupMemberResult(UUID groupId, UUID customerId, Instant joinedAt) {}
