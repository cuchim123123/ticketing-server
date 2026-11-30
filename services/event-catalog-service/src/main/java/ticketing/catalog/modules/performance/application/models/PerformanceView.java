package ticketing.catalog.modules.performance.application.models;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record PerformanceView(
    UUID performanceId,
    UUID eventId,
    UUID venueId,
    Instant startsAt,
    Instant endsAt,
    Instant lastSellableAt,
    Instant checkInOpensAt,
    Instant checkInClosesAt,
    boolean cancellationEnabled,
    Instant cancellationDeadline,
    String status,
    long version,
    Instant createdAt,
    Instant updatedAt,
    List<TicketCategoryView> categories) {
  public PerformanceView {
    categories = List.copyOf(categories);
  }
}
