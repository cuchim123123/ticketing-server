package ticketing.identity.modules.customergroup.presentation.http.updatecustomergroup;

import java.util.UUID;

public record UpdateCustomerGroupResponse(
    UUID groupId, String name, String description, String status, long version) {}
