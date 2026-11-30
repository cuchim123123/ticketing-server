package ticketing.projection.modules.readmodel.presentation.http.applybookingevent;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record ApplyBookingEventRequest(
    UUID eventId,
    @NotNull UUID bookingId,
    @NotNull UUID customerId,
    @NotBlank String bookingStatus,
    @NotBlank String paymentStatus,
    @NotBlank String fulfillmentStatus,
    long sourceVersion,
    @NotBlank String eventType,
    String payloadJson) {}
