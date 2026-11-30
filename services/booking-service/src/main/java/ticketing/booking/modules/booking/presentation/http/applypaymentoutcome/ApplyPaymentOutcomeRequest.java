package ticketing.booking.modules.booking.presentation.http.applypaymentoutcome;

import jakarta.validation.constraints.NotBlank;
import java.util.UUID;

public record ApplyPaymentOutcomeRequest(
    UUID messageId,
    UUID operationId,
    @NotBlank String outcomeType,
    UUID releaseAuthorizationId,
    String detail) {}
