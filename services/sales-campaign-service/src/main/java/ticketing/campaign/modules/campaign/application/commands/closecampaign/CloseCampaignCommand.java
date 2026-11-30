package ticketing.campaign.modules.campaign.application.commands.closecampaign;

import java.util.UUID;

public record CloseCampaignCommand(UUID campaignId, String reason, UUID operationId) {}
