package ticketing.payment.modules.payment.application.commands.authorizesaferelease;

import java.time.Instant;
import java.util.UUID;

public record AuthorizeSafeReleaseResult(
    UUID bookingId,
    boolean authorized,
    UUID releaseAuthorizationId,
    String denialReason,
    Instant evaluatedAt) {}
