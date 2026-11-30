package ticketing.admission.modules.waitingroom.application.commands.openwaitingroom;

import java.util.UUID;

public record OpenWaitingRoomResult(UUID campaignId, String status, String queueOrderPolicy) {}
