package ticketing.payment.modules.payment.presentation.http.authorizesaferelease;

import java.time.Instant;
import java.util.UUID;

public record AuthorizeSafeReleaseResponse(
    UUID bookingId,
    boolean authorized,
    UUID releaseAuthorizationId,
    String denialReason,
    Instant evaluatedAt) {}
