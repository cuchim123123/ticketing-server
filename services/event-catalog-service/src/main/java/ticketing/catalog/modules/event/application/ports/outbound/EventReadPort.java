package ticketing.catalog.modules.event.application.ports.outbound;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.catalog.modules.event.application.models.EventSummary;

public interface EventReadPort {
  Optional<EventSummary> findSummaryById(UUID eventId);

  List<EventSummary> listSummaries(String statusFilter);
}
