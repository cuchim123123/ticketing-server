package ticketing.booking.modules.booking.application.commands.startcheckout;

import java.util.UUID;

public record StartCheckoutCommand(UUID bookingId, UUID customerId, UUID paymentSessionId) {}
