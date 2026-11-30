package ticketing.ticketing.modules.ticket.application.models;

public record SignedQrCredential(String keyId, String compactJws) {}
