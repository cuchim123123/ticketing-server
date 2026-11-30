package ticketing.catalog.modules.venue.infrastructure.persistence.postgres;

import java.util.List;
import java.util.Objects;
import ticketing.catalog.modules.venue.application.models.VenueSummary;
import ticketing.catalog.modules.venue.application.ports.outbound.VenueReadPort;

public final class JpaVenueReadDao implements VenueReadPort {
  private final SpringDataVenueRepository repo;

  public JpaVenueReadDao(SpringDataVenueRepository repo) {
    this.repo = Objects.requireNonNull(repo, "repo required");
  }

  @Override
  public List<VenueSummary> listAll() {
    return repo.findAll().stream()
        .map(
            row ->
                new VenueSummary(
                    row.getId(),
                    row.getName(),
                    row.getAddress(),
                    row.getTimezone(),
                    row.getStatus(),
                    row.getVersion()))
        .toList();
  }
}
