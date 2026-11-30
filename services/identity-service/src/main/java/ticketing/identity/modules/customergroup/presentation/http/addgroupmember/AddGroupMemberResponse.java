package ticketing.identity.modules.customergroup.presentation.http.addgroupmember;

import java.time.Instant;
import java.util.UUID;

public record AddGroupMemberResponse(UUID groupId, UUID customerId, Instant joinedAt) {}
