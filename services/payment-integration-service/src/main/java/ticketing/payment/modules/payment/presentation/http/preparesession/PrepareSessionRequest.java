package ticketing.payment.modules.payment.presentation.http.preparesession;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public record PrepareSessionRequest(
    @NotNull UUID bookingId,
    @NotNull UUID performanceId,
    @NotNull UUID customerId,
    @Min(1) long amountMinorUnits,
    @NotBlank String currency,
    Instant checkoutDeadline) {}
