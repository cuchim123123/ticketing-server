package ticketing.catalog.modules.performance.presentation.http.amendticketcategorydraft;

import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

public record AmendTicketCategoryDraftRequest(
    @Size(max = 160) String name, @Positive Integer configuredCapacity, String status) {}
