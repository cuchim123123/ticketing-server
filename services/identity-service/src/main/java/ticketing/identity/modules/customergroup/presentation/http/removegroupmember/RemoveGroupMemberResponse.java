package ticketing.identity.modules.customergroup.presentation.http.removegroupmember;

import java.util.UUID;

public record RemoveGroupMemberResponse(UUID groupId, UUID customerId, boolean removed) {}
