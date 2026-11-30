package ticketing.booking.modules.booking.presentation.http.handleentitlementresult;

import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.UUID;

public record HandleEntitlementResultRequest(
    UUID messageId,
    UUID operationId,
    @NotBlank String resultType,
    Instant availableVerifiedAt,
    String reason) {}
