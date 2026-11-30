package ticketing.ticketing.modules.ticket.presentation.http.issuetickets;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record IssueTicketsRequest(
    @NotNull UUID performanceId,
    @NotNull UUID categoryId,
    @NotNull UUID customerId,
    @Min(1) int quantity,
    UUID messageId,
    UUID operationId) {}
