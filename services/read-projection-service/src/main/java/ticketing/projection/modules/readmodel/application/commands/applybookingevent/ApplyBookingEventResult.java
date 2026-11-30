package ticketing.projection.modules.readmodel.application.commands.applybookingevent;

import java.util.UUID;

public record ApplyBookingEventResult(
    UUID bookingId, long streamSequence, boolean duplicateEvent) {}
