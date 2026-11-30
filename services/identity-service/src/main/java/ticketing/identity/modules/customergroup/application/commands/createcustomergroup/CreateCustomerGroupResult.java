package ticketing.identity.modules.customergroup.application.commands.createcustomergroup;

import java.util.UUID;

public record CreateCustomerGroupResult(
    UUID groupId, String name, String description, String status, long version) {}
