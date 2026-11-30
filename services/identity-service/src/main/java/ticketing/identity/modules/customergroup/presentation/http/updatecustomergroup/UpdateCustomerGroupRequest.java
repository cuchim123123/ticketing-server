package ticketing.identity.modules.customergroup.presentation.http.updatecustomergroup;

import jakarta.validation.constraints.Size;

public record UpdateCustomerGroupRequest(
    @Size(min = 1, max = 120) String name, @Size(max = 500) String description, String status) {}
