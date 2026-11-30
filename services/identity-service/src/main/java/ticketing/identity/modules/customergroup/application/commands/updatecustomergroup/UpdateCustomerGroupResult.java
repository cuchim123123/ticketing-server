package ticketing.identity.modules.customergroup.application.commands.updatecustomergroup;

import java.util.UUID;

public record UpdateCustomerGroupResult(
    UUID groupId, String name, String description, String status, long version) {}
