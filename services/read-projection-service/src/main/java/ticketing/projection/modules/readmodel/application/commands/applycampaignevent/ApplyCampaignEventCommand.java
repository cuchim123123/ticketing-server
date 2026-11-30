package ticketing.projection.modules.readmodel.application.commands.applycampaignevent;

import java.util.UUID;

public record ApplyCampaignEventCommand(
    UUID eventId,
    UUID campaignId,
    UUID catalogEventId,
    String name,
    String visibility,
    String status,
    long revision) {}
