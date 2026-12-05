package ticketing.admission.modules.waitingroom.application.commands.closewaitingroom;

import java.util.UUID;

public record CloseWaitingRoomResult(
    UUID campaignId, String status, int revokedEntries, int revokedGrants) {}
