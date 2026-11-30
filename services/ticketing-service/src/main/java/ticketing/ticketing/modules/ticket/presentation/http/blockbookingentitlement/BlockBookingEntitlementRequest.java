package ticketing.ticketing.modules.ticket.presentation.http.blockbookingentitlement;

import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record BlockBookingEntitlementRequest(
    @NotNull UUID performanceId,
    @NotNull UUID customerId,
    String cancellationType,
    String reason,
    UUID operationId) {}
