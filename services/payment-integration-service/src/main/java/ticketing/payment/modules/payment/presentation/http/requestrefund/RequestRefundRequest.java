package ticketing.payment.modules.payment.presentation.http.requestrefund;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record RequestRefundRequest(
    @Min(1) long amountMinorUnits,
    @NotBlank String currency,
    String idempotencyKey,
    String reason) {}
