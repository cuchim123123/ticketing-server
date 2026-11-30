package ticketing.identity.modules.customergroup.presentation.http.createcustomergroup;

import java.util.UUID;

public record CreateCustomerGroupResponse(
    UUID groupId, String name, String description, String status, long version) {}
