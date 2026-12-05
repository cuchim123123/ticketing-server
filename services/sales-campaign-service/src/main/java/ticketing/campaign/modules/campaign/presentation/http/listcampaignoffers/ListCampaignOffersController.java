package ticketing.campaign.modules.campaign.presentation.http.listcampaignoffers;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersHandler;
import ticketing.campaign.modules.campaign.application.queries.listcampaignoffers.ListCampaignOffersQuery;

@RestController
public final class ListCampaignOffersController {
  private final ListCampaignOffersHandler handler;

  public ListCampaignOffersController(ListCampaignOffersHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/campaigns/{id}/offers")
  public ListCampaignOffersResponse list(@PathVariable("id") UUID campaignId, Authentication auth) {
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
    return new ListCampaignOffersResponse(
        handler.handle(new ListCampaignOffersQuery(campaignId, isAdmin, groups)).offers());
  }
}
