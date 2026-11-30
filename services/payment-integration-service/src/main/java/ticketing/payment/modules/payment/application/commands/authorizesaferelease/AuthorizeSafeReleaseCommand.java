package ticketing.payment.modules.payment.application.commands.authorizesaferelease;

import java.util.UUID;

public record AuthorizeSafeReleaseCommand(UUID bookingId, String reason) {}
