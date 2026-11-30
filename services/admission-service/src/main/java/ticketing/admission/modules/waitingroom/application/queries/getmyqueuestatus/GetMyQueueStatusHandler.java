package ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus;

import java.time.Clock;
import java.util.Objects;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomReadPort;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;

public final class GetMyQueueStatusHandler {
  private final WaitingRoomReadPort readPort;
  private final Clock clock;

  public GetMyQueueStatusHandler(WaitingRoomReadPort readPort, Clock clock) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public GetMyQueueStatusResult handle(GetMyQueueStatusQuery query) {
    Objects.requireNonNull(query, "query required");
    var status =
        readPort
            .findCustomerStatus(query.campaignId(), query.customerId(), clock.instant())
            .orElseThrow(
                () ->
                    new AdmissionDomainException(
                        "QUEUE_ENTRY_NOT_FOUND",
                        "No active queue entry for campaign " + query.campaignId()));
    return new GetMyQueueStatusResult(status);
  }
}
