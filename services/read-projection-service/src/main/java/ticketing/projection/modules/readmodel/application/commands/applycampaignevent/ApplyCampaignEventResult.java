package ticketing.projection.modules.readmodel.application.commands.applycampaignevent;

import java.util.UUID;

public record ApplyCampaignEventResult(
    UUID campaignId,
    boolean applied,
    boolean privacyPurged,
    boolean staleOrBlocked,
    long activeGeneration) {}
