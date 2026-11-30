package ticketing.catalog.modules.performance.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ticketing.catalog.modules.performance.domain.aggregates.Performance;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogEventId;
import ticketing.catalog.modules.performance.domain.valueobjects.CatalogVenueId;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryCode;
import ticketing.catalog.modules.performance.domain.valueobjects.CategoryId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceId;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformancePolicy;
import ticketing.catalog.modules.performance.domain.valueobjects.PerformanceWindow;

final class PerformancePolicyDomainTest {
  @Test
  void enforcesHalfOpenVenueScheduleOverlapSemantics() {
    Instant t10 = Instant.parse("2026-12-01T10:00:00Z");
    Instant t12 = Instant.parse("2026-12-01T12:00:00Z");
    Instant t14 = Instant.parse("2026-12-01T14:00:00Z");
    Instant t11 = Instant.parse("2026-12-01T11:00:00Z");

    PerformanceWindow morning = new PerformanceWindow(t10, t12);
    PerformanceWindow afternoon = new PerformanceWindow(t12, t14);
    PerformanceWindow overlapping = new PerformanceWindow(t11, t14);

    assertFalse(morning.overlaps(afternoon));
    assertTrue(morning.overlaps(overlapping));
  }

  @Test
  void enforcesDisjointCancellationAndCheckInWindowsAndPositiveCategoryCapacity() {
    Instant startsAt = Instant.parse("2026-12-01T19:00:00Z");
    Instant endsAt = Instant.parse("2026-12-01T22:00:00Z");
    Instant checkInOpens = Instant.parse("2026-12-01T17:00:00Z");
    Instant checkInCloses = Instant.parse("2026-12-01T21:00:00Z");

    assertThrows(
        PerformanceDomainException.class,
        () ->
            PerformancePolicy.create(
                startsAt, null, checkInOpens, checkInCloses, true, checkInOpens));
    assertThrows(
        PerformanceDomainException.class,
        () ->
            PerformancePolicy.create(
                startsAt, null, checkInOpens, checkInCloses, false, checkInOpens.minusSeconds(60)));

    PerformancePolicy policy =
        PerformancePolicy.create(
            startsAt, null, checkInOpens, checkInCloses, true, checkInOpens.minusSeconds(3600));
    assertEquals(startsAt, policy.lastSellableAt());

    Performance performance =
        Performance.createDraft(
            new PerformanceId(UUID.randomUUID()),
            new CatalogEventId(UUID.randomUUID()),
            new CatalogVenueId(UUID.randomUUID()),
            new PerformanceWindow(startsAt, endsAt),
            policy,
            Instant.parse("2026-11-01T00:00:00Z"));

    assertThrows(
        PerformanceDomainException.class,
        () ->
            performance.configureCategory(
                new CategoryId(UUID.randomUUID()),
                CategoryCode.of("GA"),
                "General Admission",
                0,
                Instant.parse("2026-11-01T00:01:00Z")));
  }
}
