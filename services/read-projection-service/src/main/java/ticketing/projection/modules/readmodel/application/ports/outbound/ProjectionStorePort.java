package ticketing.projection.modules.readmodel.application.ports.outbound;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;

/**
 * Generation-aware document projection store (MongoDB production adapter target; concurrent
 * generation-isolated implementation provided for offline/local execution). Supports shadow
 * generation rebuilds with atomic cutover and strict per-source-aggregate version monotonicity.
 */
public interface ProjectionStorePort {
  long activeGeneration();

  /** Returns the currently rebuilding shadow generation (if any) for live dual-writes (AUD-25). */
  default Optional<Long> activeShadowGeneration() {
    return Optional.empty();
  }

  /**
   * Executes inbox deduplication, projection mutations, tombstones, and outbox-task staging inside
   * a single atomic store transaction (MongoDB replica-set multi-document transaction; AUD-03).
   */
  default <T> T executeAtomically(Supplier<T> work) {
    return work.get();
  }

  default void enqueueOutboxTask(ProjectionOutboxTask task) {}

  default List<ProjectionOutboxTask> claimPendingOutboxTasks(
      String ownerId, Instant now, int leaseSeconds, int limit) {
    return List.of();
  }

  default void markOutboxTaskCompleted(String taskId) {}

  default void recordOutboxTaskFailure(
      String taskId, String errorMessage, Instant now, int maxAttempts) {}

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

  /** Mirrors a booking projection into a rebuilding shadow generation without re-sequencing. */
  default void mirrorBookingProjection(
      long generation,
      UUID bookingId,
      UUID customerId,
      String bookingStatus,
      String paymentStatus,
      String fulfillmentStatus,
      long latestSequence,
      long sourceVersion,
      Instant occurredAt) {}

  Optional<BookingProjectionView> findBookingProjection(long generation, UUID bookingId);

  List<BookingStreamEvent> listBookingEventsAfter(UUID bookingId, long afterSequence);

  long allocateShadowGeneration();

  void copyUnrebuiltCollections(long fromGeneration, long toGeneration);

  void cutoverActiveGeneration(long shadowGeneration);

  default void abortShadowGeneration(long shadowGeneration) {}
}
