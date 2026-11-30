package ticketing.projection.modules.readmodel.presentation.http.applybookingevent;

import java.util.UUID;

public record ApplyBookingEventResponse(
    UUID bookingId, long streamSequence, boolean duplicateEvent) {}
