package ticketing.projection.modules.readmodel.application.commands.applybookingevent;

import java.util.UUID;

public record ApplyBookingEventCommand(
    UUID eventId,
    UUID bookingId,
    UUID customerId,
    String bookingStatus,
    String paymentStatus,
    String fulfillmentStatus,
    long sourceVersion,
    String eventType,
    String payloadJson) {}
