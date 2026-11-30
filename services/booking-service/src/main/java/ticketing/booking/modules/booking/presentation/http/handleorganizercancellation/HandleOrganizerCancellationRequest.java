package ticketing.booking.modules.booking.presentation.http.handleorganizercancellation;

import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record HandleOrganizerCancellationRequest(
    @NotNull UUID performanceId, UUID messageId, UUID operationId, String reason) {}
