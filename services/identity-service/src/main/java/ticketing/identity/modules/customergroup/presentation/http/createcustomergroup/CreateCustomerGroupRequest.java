package ticketing.identity.modules.customergroup.presentation.http.createcustomergroup;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateCustomerGroupRequest(
    @NotBlank @Size(min = 1, max = 120) String name, @Size(max = 500) String description) {}
