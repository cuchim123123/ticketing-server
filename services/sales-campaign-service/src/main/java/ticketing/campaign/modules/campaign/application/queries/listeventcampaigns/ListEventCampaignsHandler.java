package ticketing.campaign.modules.campaign.application.queries.listeventcampaigns;

import java.util.Objects;
import ticketing.campaign.modules.campaign.application.ports.outbound.CampaignReadPort;

public final class ListEventCampaignsHandler {
  private final CampaignReadPort readPort;

  public ListEventCampaignsHandler(CampaignReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ListEventCampaignsResult handle(ListEventCampaignsQuery query) {
    Objects.requireNonNull(query, "query required");
    return new ListEventCampaignsResult(
        readPort.listVisibleByEventId(
            query.eventId(), query.isOrganizerAdmin(), query.callerGroupIds()));
  }
}
