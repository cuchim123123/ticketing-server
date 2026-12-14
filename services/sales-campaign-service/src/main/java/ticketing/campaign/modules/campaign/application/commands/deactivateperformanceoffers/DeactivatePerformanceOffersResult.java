package ticketing.campaign.modules.campaign.application.commands.deactivateperformanceoffers;

import java.util.UUID;

public record DeactivatePerformanceOffersResult(
    UUID performanceId,
    int campaignsClosed,
    int campaignsPartiallyDeactivated,
    boolean duplicateDelivery) {}
