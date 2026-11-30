package ticketing.booking.modules.booking.application.queries.getbookingdetail;

import java.util.UUID;

public record GetBookingDetailQuery(UUID bookingId, UUID requesterId, boolean admin) {}
