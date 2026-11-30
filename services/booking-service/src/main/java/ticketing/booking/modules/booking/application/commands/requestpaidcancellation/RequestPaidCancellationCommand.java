package ticketing.booking.modules.booking.application.commands.requestpaidcancellation;

import java.util.UUID;

public record RequestPaidCancellationCommand(UUID bookingId, UUID customerId, String reason) {}
