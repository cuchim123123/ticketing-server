package ticketing.campaign.modules.campaign.application.commands.activatecampaign;

import java.util.UUID;

public record ActivateCampaignCommand(UUID campaignId, UUID operationId) {}
