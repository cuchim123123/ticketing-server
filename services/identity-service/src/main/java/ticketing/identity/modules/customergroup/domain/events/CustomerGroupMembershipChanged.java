package ticketing.identity.modules.customergroup.domain.events;

import java.time.Instant;
import java.util.UUID;
import ticketing.identity.modules.customergroup.domain.valueobjects.GroupId;

public record CustomerGroupMembershipChanged(
    GroupId groupId, UUID customerId, String action, Instant occurredAt) {}
