package ticketing.campaign.modules.campaign.presentation.http.listeventcampaigns;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.queries.listeventcampaigns.ListEventCampaignsHandler;
import ticketing.campaign.modules.campaign.application.queries.listeventcampaigns.ListEventCampaignsQuery;

@RestController
public final class ListEventCampaignsController {
  private final ListEventCampaignsHandler handler;

  public ListEventCampaignsController(ListEventCampaignsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/events/{id}/campaigns")
  public ListEventCampaignsResponse list(@PathVariable("id") UUID eventId, Authentication auth) {
    boolean isAdmin =
        auth != null
            && auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .anyMatch(
                    a -> "ROLE_ORGANIZER_ADMIN".equals(a) || "ROLE_INTERNAL_SERVICE".equals(a));
    Set<UUID> groups =
        auth == null
            ? Set.of()
            : auth.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .filter(a -> a.startsWith("GROUP_"))
                .map(a -> UUID.fromString(a.substring(6)))
                .collect(Collectors.toSet());
    return new ListEventCampaignsResponse(
        handler.handle(new ListEventCampaignsQuery(eventId, isAdmin, groups)).campaigns());
  }
}
