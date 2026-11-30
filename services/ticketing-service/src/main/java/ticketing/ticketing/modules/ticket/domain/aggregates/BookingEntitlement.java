package ticketing.ticketing.modules.ticket.domain.aggregates;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;
import ticketing.ticketing.modules.ticket.domain.valueobjects.AvailabilityStatus;
import ticketing.ticketing.modules.ticket.domain.valueobjects.EntitlementStatus;

/**
 * Authoritative BookingEntitlement supporting irreversible pre-issuance BLOCKED tombstones (ADR-06
 * / CV-10 / CV-25 / CV-26) and explicit separation of CREATED vs post-commit verified AVAILABLE
 * before check-in close K (ADR-07 / O-09 / CV-21 / CV-22).
 */
public final class BookingEntitlement {
  private final UUID bookingId;
  private final UUID performanceId;
  private final UUID customerId;
  private final int expectedQuantity;
  private EntitlementStatus entitlementStatus;
  private AvailabilityStatus availabilityStatus;
  private Instant availableVerifiedAt;
  private String blockedReason;
  private final long version;
  private final Instant createdAt;
  private Instant updatedAt;

  public BookingEntitlement(
      UUID bookingId,
      UUID performanceId,
      UUID customerId,
      int expectedQuantity,
      EntitlementStatus entitlementStatus,
      AvailabilityStatus availabilityStatus,
      Instant availableVerifiedAt,
      String blockedReason,
      long version,
      Instant createdAt,
      Instant updatedAt) {
    this.bookingId = Objects.requireNonNull(bookingId, "bookingId required");
    this.performanceId = Objects.requireNonNull(performanceId, "performanceId required");
    this.customerId = Objects.requireNonNull(customerId, "customerId required");
    this.expectedQuantity = expectedQuantity;
    this.entitlementStatus =
        Objects.requireNonNull(entitlementStatus, "entitlementStatus required");
    this.availabilityStatus =
        Objects.requireNonNull(availabilityStatus, "availabilityStatus required");
    this.availableVerifiedAt = availableVerifiedAt;
    this.blockedReason = blockedReason;
    this.version = version;
    this.createdAt = Objects.requireNonNull(createdAt, "createdAt required");
    this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt required");
  }

  public static BookingEntitlement createIssued(
      UUID bookingId, UUID performanceId, UUID customerId, int expectedQuantity, Instant now) {
    if (expectedQuantity <= 0) {
      throw new TicketingDomainException("INVALID_QUANTITY", "expectedQuantity must be > 0");
    }
    return new BookingEntitlement(
        bookingId,
        performanceId,
        customerId,
        expectedQuantity,
        EntitlementStatus.ACTIVE,
        AvailabilityStatus.CREATED,
        null,
        null,
        0L,
        now,
        now);
  }

  public static BookingEntitlement createBlockedTombstone(
      UUID bookingId, UUID performanceId, UUID customerId, String reason, Instant now) {
    return new BookingEntitlement(
        bookingId,
        performanceId,
        customerId,
        0,
        EntitlementStatus.BLOCKED,
        AvailabilityStatus.BLOCKED,
        null,
        reason,
        0L,
        now,
        now);
  }

  public void markVerifiedAvailable(Instant verifiedAt, Instant checkInClosesAt, Instant now) {
    if (entitlementStatus == EntitlementStatus.BLOCKED) {
      throw new TicketingDomainException(
          "ENTITLEMENT_BLOCKED", "Blocked entitlement cannot become AVAILABLE");
    }
    if (!verifiedAt.isBefore(checkInClosesAt)) {
      throw new TicketingDomainException(
          "VERIFICATION_PAST_CHECKIN_CLOSE",
          "Availability verification must complete strictly before check-in close K");
    }
    this.availabilityStatus = AvailabilityStatus.AVAILABLE;
    this.availableVerifiedAt = verifiedAt;
    this.updatedAt = now;
  }

  public void blockIrreversibly(String reason, Instant now) {
    this.entitlementStatus = EntitlementStatus.BLOCKED;
    this.availabilityStatus = AvailabilityStatus.BLOCKED;
    this.blockedReason = reason;
    this.updatedAt = Objects.requireNonNull(now, "now required");
  }

  public UUID bookingId() {
    return bookingId;
  }

  public UUID performanceId() {
    return performanceId;
  }

  public UUID customerId() {
    return customerId;
  }

  public int expectedQuantity() {
    return expectedQuantity;
  }

  public EntitlementStatus entitlementStatus() {
    return entitlementStatus;
  }

  public AvailabilityStatus availabilityStatus() {
    return availabilityStatus;
  }

  public Instant availableVerifiedAt() {
    return availableVerifiedAt;
  }

  public String blockedReason() {
    return blockedReason;
  }

  public long version() {
    return version;
  }

  public Instant createdAt() {
    return createdAt;
  }

  public Instant updatedAt() {
    return updatedAt;
  }
}
