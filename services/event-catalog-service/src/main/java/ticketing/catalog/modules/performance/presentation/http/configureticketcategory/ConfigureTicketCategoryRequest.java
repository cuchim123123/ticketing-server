package ticketing.catalog.modules.performance.presentation.http.configureticketcategory;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

public record ConfigureTicketCategoryRequest(
    @NotBlank @Size(max = 64) String code,
    @NotBlank @Size(max = 160) String name,
    @Positive int configuredCapacity) {}
