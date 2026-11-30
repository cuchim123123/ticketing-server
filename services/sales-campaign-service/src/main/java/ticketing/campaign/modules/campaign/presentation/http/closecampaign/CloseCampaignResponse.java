package ticketing.campaign.modules.campaign.presentation.http.closecampaign;

import java.time.Instant;
import java.util.UUID;

public record CloseCampaignResponse(
    UUID campaignId, String status, long revision, boolean terminalClosed, Instant updatedAt) {}
