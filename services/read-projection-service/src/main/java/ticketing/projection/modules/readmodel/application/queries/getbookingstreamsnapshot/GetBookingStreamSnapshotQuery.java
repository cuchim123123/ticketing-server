package ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot;

import java.util.UUID;

public record GetBookingStreamSnapshotQuery(
    UUID bookingId, UUID requesterId, boolean admin, long afterSequence) {}
