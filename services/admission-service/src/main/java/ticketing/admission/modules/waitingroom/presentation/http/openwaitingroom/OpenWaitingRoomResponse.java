package ticketing.admission.modules.waitingroom.presentation.http.openwaitingroom;

import java.util.UUID;

public record OpenWaitingRoomResponse(UUID campaignId, String status, String queueOrderPolicy) {}
