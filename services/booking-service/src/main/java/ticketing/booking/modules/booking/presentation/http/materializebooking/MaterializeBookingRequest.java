package ticketing.booking.modules.booking.presentation.http.materializebooking;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public record MaterializeBookingRequest(
    UUID messageId,
    UUID operationId,
    @NotNull UUID reservationId,
    @NotNull UUID customerId,
    @NotNull UUID eventId,
    @NotNull UUID performanceId,
    @NotNull UUID campaignId,
    @NotNull UUID offerId,
    @NotNull UUID categoryId,
    @Min(1) int quantity,
    @Min(0) long unitPriceMinor,
    @NotBlank String currency,
    @NotNull Instant checkoutDeadline,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    @NotNull Instant checkInClosesAt) {}
