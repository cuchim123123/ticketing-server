package ticketing.admission.modules.waitingroom.application.commands.freezecohort;

import java.util.UUID;

public record FreezeCohortResult(
    UUID campaignId, String seedHex, int rankedPrequeueCount, boolean cohortFrozen) {}
