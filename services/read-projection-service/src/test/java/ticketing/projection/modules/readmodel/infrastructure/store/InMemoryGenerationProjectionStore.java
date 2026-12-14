package ticketing.projection.modules.readmodel.infrastructure.store;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

public final class InMemoryGenerationProjectionStore implements ProjectionStorePort {
  private final AtomicLong activeGen = new AtomicLong(1L);
  private final AtomicLong maxAllocatedGen = new AtomicLong(1L);
  private final AtomicLong activeShadowGen = new AtomicLong(0L);
  private final Set<UUID> processedEvents = ConcurrentHashMap.newKeySet();
  private final Map<Long, GenerationBucket> buckets = new ConcurrentHashMap<>();
  private final Map<UUID, Long> privacyTombstones = new ConcurrentHashMap<>();
  private final Map<UUID, AtomicLong> bookingSequences = new ConcurrentHashMap<>();
  private final Map<UUID, List<BookingStreamEvent>> bookingEventLogs = new ConcurrentHashMap<>();
  private final Map<String, StoredOutboxTask> outboxTasks = new ConcurrentHashMap<>();

  private record StoredOutboxTask(
      ProjectionOutboxTask task, String status, String leaseOwner, Instant leaseUntil) {}

  public InMemoryGenerationProjectionStore() {
    buckets.put(1L, new GenerationBucket());
  }

  @Override
  public long activeGeneration() {
    return activeGen.get();
  }

  @Override
  public Optional<Long> activeShadowGeneration() {
    long shadow = activeShadowGen.get();
    return shadow > activeGen.get() ? Optional.of(shadow) : Optional.empty();
  }

  @Override
  public boolean markEventProcessedOnce(UUID eventId) {
    return processedEvents.add(eventId);
  }

  @Override
  public void enqueueOutboxTask(ProjectionOutboxTask task) {
    outboxTasks.putIfAbsent(
        task.taskId(), new StoredOutboxTask(task, "PENDING", "", Instant.EPOCH));
  }

  @Override
  public List<ProjectionOutboxTask> claimPendingOutboxTasks(
      String ownerId, Instant now, int leaseSeconds, int limit) {
    List<ProjectionOutboxTask> claimed = new ArrayList<>();
    List<StoredOutboxTask> candidates =
        outboxTasks.values().stream()
            .filter(t -> "PENDING".equals(t.status()))
            .filter(t -> !t.leaseUntil().isAfter(now) || ownerId.equals(t.leaseOwner()))
            .sorted(Comparator.comparing(t -> t.task().occurredAt()))
            .toList();
    for (StoredOutboxTask cand : candidates) {
      if (claimed.size() >= Math.max(1, limit)) {
        break;
      }
      StoredOutboxTask updated =
          outboxTasks.computeIfPresent(
              cand.task().taskId(),
              (id, cur) -> {
                if (!"PENDING".equals(cur.status())) {
                  return cur;
                }
                if (cur.leaseUntil().isAfter(now) && !ownerId.equals(cur.leaseOwner())) {
                  return cur;
                }
                return new StoredOutboxTask(
                    cur.task(), "PENDING", ownerId, now.plusSeconds(Math.max(5, leaseSeconds)));
              });
      if (updated != null
          && ownerId.equals(updated.leaseOwner())
          && "PENDING".equals(updated.status())) {
        claimed.add(updated.task());
      }
    }
    return List.copyOf(claimed);
  }

  @Override
  public void markOutboxTaskCompleted(String taskId) {
    outboxTasks.computeIfPresent(
        taskId, (id, cur) -> new StoredOutboxTask(cur.task(), "COMPLETED", "", Instant.EPOCH));
  }

  @Override
  public void recordOutboxTaskFailure(
      String taskId, String errorMessage, Instant now, int maxAttempts) {
    outboxTasks.computeIfPresent(
        taskId,
        (id, cur) -> {
          if (!"PENDING".equals(cur.status())) {
            return cur;
          }
          int nextAttempts = cur.task().attempts() + 1;
          ProjectionOutboxTask nextTask =
              new ProjectionOutboxTask(
                  cur.task().taskId(),
                  cur.task().taskType(),
                  cur.task().targetKey(),
                  cur.task().version(),
                  cur.task().payloadJson(),
                  cur.task().bookingId(),
                  cur.task().streamSequence(),
                  cur.task().eventType(),
                  cur.task().occurredAt(),
                  nextAttempts);
          String nextStatus = nextAttempts >= Math.max(1, maxAttempts) ? "POISON" : "PENDING";
          return new StoredOutboxTask(nextTask, nextStatus, "", Instant.EPOCH);
        });
  }

  public List<ProjectionOutboxTask> listPendingOutboxTasks() {
    return outboxTasks.values().stream()
        .filter(t -> "PENDING".equals(t.status()))
        .map(StoredOutboxTask::task)
        .toList();
  }

  @Override
  public boolean upsertEventListing(long generation, EventListingView listing) {
    GenerationBucket bucket = bucket(generation);
    final boolean[] applied = {false};
    bucket.events.compute(
        listing.eventId(),
        (k, existing) -> {
          if (existing != null && listing.sourceVersion() < existing.sourceVersion()) {
            return existing;
          }
          applied[0] = true;
          return listing;
        });
    return applied[0];
  }

  @Override
  public List<EventListingView> listPublicEvents(long generation) {
    return bucket(generation).events.values().stream()
        .filter(e -> "PUBLISHED".equalsIgnoreCase(e.status()))
        .sorted(Comparator.comparing(EventListingView::slug))
        .toList();
  }

  @Override
  public boolean upsertCampaign(long generation, CampaignProjectionView campaign) {
    Long tombstoneRev = privacyTombstones.get(campaign.campaignId());
    if (tombstoneRev != null
        && "PUBLIC".equalsIgnoreCase(campaign.visibility())
        && campaign.revision() <= tombstoneRev) {
      return false;
    }
    GenerationBucket bucket = bucket(generation);
    final boolean[] applied = {false};
    bucket.campaigns.compute(
        campaign.campaignId(),
        (k, existing) -> {
          if (existing != null) {
            if (campaign.revision() < existing.revision()) {
              return existing;
            }
            if (campaign.revision() == existing.revision()
                && "RESTRICTED".equalsIgnoreCase(existing.visibility())
                && !"RESTRICTED".equalsIgnoreCase(campaign.visibility())) {
              return existing;
            }
          }
          applied[0] = true;
          return campaign;
        });
    return applied[0];
  }

  @Override
  public Optional<CampaignProjectionView> findCampaign(long generation, UUID campaignId) {
    return Optional.ofNullable(bucket(generation).campaigns.get(campaignId));
  }

  @Override
  public List<CampaignProjectionView> listPublicCampaigns(long generation) {
    return bucket(generation).campaigns.values().stream()
        .filter(c -> "PUBLIC".equalsIgnoreCase(c.visibility()))
        .filter(
            c -> {
              Long tomb = privacyTombstones.get(c.campaignId());
              return tomb == null || c.revision() > tomb;
            })
        .sorted(Comparator.comparing(CampaignProjectionView::name))
        .toList();
  }

  @Override
  public void recordPrivacyTombstone(UUID campaignId, long revision, Instant purgedAt) {
    privacyTombstones.merge(campaignId, revision, Math::max);
  }

  @Override
  public void clearPrivacyTombstoneIfSuperseded(UUID campaignId, long revision) {
    privacyTombstones.computeIfPresent(
        campaignId, (k, existing) -> revision > existing ? null : existing);
  }

  @Override
  public Optional<Long> findPrivacyTombstoneRevision(UUID campaignId) {
    return Optional.ofNullable(privacyTombstones.get(campaignId));
  }

  @Override
  public boolean upsertOfferAvailability(long generation, OfferAvailabilityView availability) {
    GenerationBucket bucket = bucket(generation);
    String key = availability.performanceId() + ":" + availability.offerId();
    final boolean[] applied = {false};
    bucket.availability.compute(
        key,
        (k, existing) -> {
          if (existing != null && availability.sourceVersion() < existing.sourceVersion()) {
            return existing;
          }
          applied[0] = true;
          return availability;
        });
    return applied[0];
  }

  @Override
  public List<OfferAvailabilityView> listAvailabilityForPerformance(
      long generation, UUID performanceId) {
    return bucket(generation).availability.values().stream()
        .filter(a -> a.performanceId().equals(performanceId))
        .sorted(Comparator.comparing(a -> a.offerId().toString()))
        .toList();
  }

  @Override
  public BookingStreamEvent recordBookingUpdate(
      long generation,
      UUID bookingId,
      UUID customerId,
      String bookingStatus,
      String paymentStatus,
      String fulfillmentStatus,
      long sourceVersion,
      String eventType,
      String payloadJson,
      Instant occurredAt) {
    long seq =
        bookingSequences.computeIfAbsent(bookingId, k -> new AtomicLong(0L)).incrementAndGet();
    BookingStreamEvent event =
        new BookingStreamEvent(seq, bookingId, eventType, payloadJson, occurredAt);
    List<BookingStreamEvent> log =
        bookingEventLogs.computeIfAbsent(bookingId, k -> new ArrayList<>());
    List<BookingStreamEvent> snapshot;
    synchronized (log) {
      log.add(event);
      snapshot = List.copyOf(log);
    }
    GenerationBucket bucket = bucket(generation);
    bucket.bookings.compute(
        bookingId,
        (k, existing) -> {
          if (existing != null && sourceVersion < existing.sourceVersion()) {
            return existing;
          }
          return new BookingProjectionView(
              bookingId,
              customerId,
              bookingStatus,
              paymentStatus,
              fulfillmentStatus,
              seq,
              sourceVersion,
              occurredAt,
              snapshot);
        });
    return event;
  }

  @Override
  public void mirrorBookingProjection(
      long generation,
      UUID bookingId,
      UUID customerId,
      String bookingStatus,
      String paymentStatus,
      String fulfillmentStatus,
      long latestSequence,
      long sourceVersion,
      Instant occurredAt) {
    List<BookingStreamEvent> recent =
        listBookingEventsAfter(bookingId, Math.max(0L, latestSequence - 20L));
    bucket(generation)
        .bookings
        .compute(
            bookingId,
            (k, existing) -> {
              if (existing != null && sourceVersion < existing.sourceVersion()) {
                return existing;
              }
              return new BookingProjectionView(
                  bookingId,
                  customerId,
                  bookingStatus,
                  paymentStatus,
                  fulfillmentStatus,
                  latestSequence,
                  sourceVersion,
                  occurredAt,
                  recent);
            });
  }

  @Override
  public Optional<BookingProjectionView> findBookingProjection(long generation, UUID bookingId) {
    return Optional.ofNullable(bucket(generation).bookings.get(bookingId));
  }

  @Override
  public List<BookingStreamEvent> listBookingEventsAfter(UUID bookingId, long afterSequence) {
    List<BookingStreamEvent> log = bookingEventLogs.get(bookingId);
    if (log == null) {
      return List.of();
    }
    synchronized (log) {
      return log.stream().filter(e -> e.sequence() > afterSequence).toList();
    }
  }

  @Override
  public long allocateShadowGeneration() {
    long next = maxAllocatedGen.incrementAndGet();
    buckets.put(next, new GenerationBucket());
    activeShadowGen.set(next);
    return next;
  }

  @Override
  public void copyUnrebuiltCollections(long fromGeneration, long toGeneration) {
    GenerationBucket from = bucket(fromGeneration);
    GenerationBucket to = bucket(toGeneration);
    for (Map.Entry<String, OfferAvailabilityView> entry : from.availability.entrySet()) {
      to.availability.putIfAbsent(entry.getKey(), entry.getValue());
    }
    for (Map.Entry<UUID, BookingProjectionView> entry : from.bookings.entrySet()) {
      to.bookings.putIfAbsent(entry.getKey(), entry.getValue());
    }
  }

  @Override
  public void cutoverActiveGeneration(long shadowGeneration) {
    if (!buckets.containsKey(shadowGeneration)) {
      throw new IllegalArgumentException("Unknown shadow generation: " + shadowGeneration);
    }
    activeGen.set(shadowGeneration);
    activeShadowGen.compareAndSet(shadowGeneration, 0L);
  }

  @Override
  public void abortShadowGeneration(long shadowGeneration) {
    activeShadowGen.compareAndSet(shadowGeneration, 0L);
  }

  private GenerationBucket bucket(long generation) {
    return buckets.computeIfAbsent(generation, k -> new GenerationBucket());
  }

  private static final class GenerationBucket {
    private final Map<UUID, EventListingView> events = new ConcurrentHashMap<>();
    private final Map<UUID, CampaignProjectionView> campaigns = new ConcurrentHashMap<>();
    private final Map<String, OfferAvailabilityView> availability = new ConcurrentHashMap<>();
    private final Map<UUID, BookingProjectionView> bookings = new ConcurrentHashMap<>();
  }
}
