package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.UUID;

public record EventListingView(
    UUID eventId,
    String slug,
    String title,
    String status,
    long sourceVersion,
    Instant updatedAt) {}
