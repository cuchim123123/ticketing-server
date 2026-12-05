package ticketing.admission.modules.waitingroom.application.commands.closewaitingroom;

import java.util.Objects;
import java.util.UUID;

public record CloseWaitingRoomCommand(UUID campaignId, String reason) {
  public CloseWaitingRoomCommand {
    Objects.requireNonNull(campaignId, "campaignId required");
  }
}
