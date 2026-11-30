package ticketing.projection.modules.readmodel.application.models;

import java.time.Instant;
import java.util.UUID;

public record CampaignProjectionView(
    UUID campaignId,
    UUID eventId,
    String name,
    String visibility,
    String status,
    long revision,
    Instant updatedAt) {}
