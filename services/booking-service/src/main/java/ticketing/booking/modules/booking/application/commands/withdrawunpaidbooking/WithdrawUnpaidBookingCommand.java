package ticketing.booking.modules.booking.application.commands.withdrawunpaidbooking;

import java.util.UUID;

public record WithdrawUnpaidBookingCommand(UUID bookingId, UUID customerId, String reason) {}
