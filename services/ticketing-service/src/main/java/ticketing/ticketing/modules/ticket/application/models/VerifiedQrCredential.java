package ticketing.ticketing.modules.ticket.application.models;

import java.util.UUID;

public record VerifiedQrCredential(
    UUID ticketId,
    UUID bookingId,
    UUID performanceId,
    UUID categoryId,
    int credentialVersion,
    String keyId) {}
