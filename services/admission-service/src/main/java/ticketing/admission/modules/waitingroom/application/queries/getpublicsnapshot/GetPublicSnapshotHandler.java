package ticketing.admission.modules.waitingroom.application.queries.getpublicsnapshot;

import java.time.Clock;
import java.util.Objects;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;

public final class GetPublicSnapshotHandler {
  private final WaitingRoomReadPort readPort;
  private final Clock clock;

  public GetPublicSnapshotHandler(WaitingRoomReadPort readPort, Clock clock) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public GetPublicSnapshotResult handle(GetPublicSnapshotQuery query) {
    Objects.requireNonNull(query, "query required");
    var snap =
        readPort
            .findPublicSnapshot(query.campaignId(), clock.instant())
            .orElseThrow(
                () ->
                    new AdmissionDomainException(
                        "ROOM_NOT_FOUND", "Waiting room not found: " + query.campaignId()));
    return new GetPublicSnapshotResult(snap);
  }
}
