package ticketing.booking.modules.booking.application.commands.handleentitlementresult;

import java.time.Instant;
import java.util.UUID;

public record HandleEntitlementResultCommand(
    UUID bookingId,
    UUID messageId,
    UUID operationId,
    String resultType,
    Instant availableVerifiedAt,
    String reason) {}
