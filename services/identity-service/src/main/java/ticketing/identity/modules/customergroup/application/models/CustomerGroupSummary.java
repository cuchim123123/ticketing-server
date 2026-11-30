package ticketing.identity.modules.customergroup.application.models;

import java.util.UUID;

public record CustomerGroupSummary(
    UUID groupId, String name, String description, String status, long version) {}
