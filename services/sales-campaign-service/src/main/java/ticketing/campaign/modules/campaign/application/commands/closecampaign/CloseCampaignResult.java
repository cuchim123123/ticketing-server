package ticketing.campaign.modules.campaign.application.commands.closecampaign;

import java.time.Instant;
import java.util.UUID;

public record CloseCampaignResult(
    UUID campaignId, String status, long revision, boolean terminalClosed, Instant updatedAt) {}
