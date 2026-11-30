package ticketing.projection.modules.readmodel.presentation.http.applycampaignevent;

import java.util.UUID;

public record ApplyCampaignEventResponse(
    UUID campaignId,
    boolean applied,
    boolean privacyPurged,
    boolean staleOrBlocked,
    long activeGeneration) {}
