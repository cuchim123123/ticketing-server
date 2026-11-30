package ticketing.identity.modules.customergroup.application.commands.updatecustomergroup;

import java.util.UUID;

public record UpdateCustomerGroupCommand(
    UUID groupId, String name, String description, String status) {}
