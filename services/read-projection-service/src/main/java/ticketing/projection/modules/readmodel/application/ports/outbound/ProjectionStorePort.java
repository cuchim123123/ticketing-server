package ticketing.projection.modules.readmodel.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;

/**
 * Generation-aware document projection store (MongoDB production adapter target; concurrent
 * generation-isolated implementation provided for offline/local execution). Supports shadow
 * generation rebuilds with atomic cutover and strict per-source-aggregate version monotonicity.
 */
public interface ProjectionStorePort {
  long activeGeneration();

  boolean markEventProcessedOnce(UUID eventId);

  boolean upsertEventListing(long generation, EventListingView listing);

  List<EventListingView> listPublicEvents(long generation);

  boolean upsertCampaign(long generation, CampaignProjectionView campaign);

  Optional<CampaignProjectionView> findCampaign(long generation, UUID campaignId);

  List<CampaignProjectionView> listPublicCampaigns(long generation);

  void recordPrivacyTombstone(UUID campaignId, long revision, Instant purgedAt);

  void clearPrivacyTombstoneIfSuperseded(UUID campaignId, long revision);

  Optional<Long> findPrivacyTombstoneRevision(UUID campaignId);

  boolean upsertOfferAvailability(long generation, OfferAvailabilityView availability);

  List<OfferAvailabilityView> listAvailabilityForPerformance(long generation, UUID performanceId);

  BookingStreamEvent recordBookingUpdate(
      long generation,
      UUID bookingId,
      UUID customerId,
      String bookingStatus,
      String paymentStatus,
      String fulfillmentStatus,
      long sourceVersion,
      String eventType,
      String payloadJson,
      Instant occurredAt);

  Optional<BookingProjectionView> findBookingProjection(long generation, UUID bookingId);

  List<BookingStreamEvent> listBookingEventsAfter(UUID bookingId, long afterSequence);

  long allocateShadowGeneration();

  void copyUnrebuiltCollections(long fromGeneration, long toGeneration);

  void cutoverActiveGeneration(long shadowGeneration);
}
