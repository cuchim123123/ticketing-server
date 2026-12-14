package ticketing.projection.modules.readmodel.infrastructure.mongo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.conversions.Bson;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.models.ProjectionOutboxTask;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

/**
 * Production MongoDB generation-fenced document store implementing {@link ProjectionStorePort} with
 * fail-closed replica-set multi-document transactions bound via {@link #executeAtomically}, atomic
 * CAS monotonic version upserts, duplicate-key inbox deduplication, privacy tombstone enforcement,
 * and durable post-commit {@code projection_outbox_tasks} staging (AUD-03).
 */
public final class MongoGenerationProjectionStore implements ProjectionStorePort {
  private static final int DUPLICATE_KEY_ERROR = 11000;
  private static final int NAMESPACE_EXISTS_ERROR = 48;

  private final MongoClient mongoClient;
  private final MongoDatabase db;
  private final ObjectMapper objectMapper;
  private final ThreadLocal<ClientSession> activeSession = new ThreadLocal<>();

  public MongoGenerationProjectionStore(
      MongoClient mongoClient, String databaseName, ObjectMapper objectMapper) {
    this.mongoClient = Objects.requireNonNull(mongoClient, "mongoClient required");
    this.db =
        mongoClient.getDatabase(Objects.requireNonNull(databaseName, "databaseName required"));
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    ensureMetaAndIndexes();
  }

  private void ensureMetaAndIndexes() {
    for (String colName :
        List.of(
            "projection_meta",
            "projection_inbox",
            "projection_events",
            "projection_campaigns",
            "projection_privacy_tombstones",
            "projection_availability",
            "projection_bookings",
            "projection_booking_seq",
            "projection_booking_timeline",
            "projection_outbox_tasks")) {
      try {
        db.createCollection(colName);
      } catch (MongoCommandException ex) {
        if (ex.getErrorCode() != NAMESPACE_EXISTS_ERROR) {
          throw ex;
        }
      }
    }
    MongoCollection<Document> meta = db.getCollection("projection_meta");
    if (meta.find(Filters.eq("_id", "generations")).first() == null) {
      try {
        meta.insertOne(
            new Document("_id", "generations")
                .append("activeGeneration", 1L)
                .append("nextShadowGeneration", 2L));
      } catch (MongoWriteException ex) {
        if (ex.getCode() != DUPLICATE_KEY_ERROR) {
          throw ex;
        }
      }
    }
    db.getCollection("projection_events")
        .createIndex(
            Indexes.ascending("generation", "publiclyVisible", "eventId"),
            new IndexOptions().name("idx_events_gen_visible"));
    db.getCollection("projection_campaigns")
        .createIndex(
            Indexes.ascending("generation", "visibility", "campaignId"),
            new IndexOptions().name("idx_campaigns_gen_visibility"));
    db.getCollection("projection_availability")
        .createIndex(
            Indexes.ascending("generation", "performanceId", "offerId"),
            new IndexOptions().name("idx_avail_gen_perf"));
    db.getCollection("projection_bookings")
        .createIndex(
            Indexes.ascending("generation", "bookingId"),
            new IndexOptions().name("idx_bookings_gen_id"));
    db.getCollection("projection_booking_timeline")
        .createIndex(
            Indexes.ascending("bookingId", "sequence"),
            new IndexOptions().name("idx_timeline_booking_seq"));
    db.getCollection("projection_outbox_tasks")
        .createIndex(
            Indexes.ascending("status", "leaseUntilMs", "occurredAt"),
            new IndexOptions().name("idx_outbox_status_lease"));
  }

  @Override
  public <T> T executeAtomically(Supplier<T> work) {
    Objects.requireNonNull(work, "work required");
    if (activeSession.get() != null) {
      return work.get();
    }
    try (ClientSession session = mongoClient.startSession()) {
      activeSession.set(session);
      try {
        return session.withTransaction(work::get);
      } finally {
        activeSession.remove();
      }
    }
  }

  @Override
  public long activeGeneration() {
    ClientSession session = activeSession.get();
    MongoCollection<Document> meta = db.getCollection("projection_meta");
    Document doc =
        session != null
            ? meta.find(session, Filters.eq("_id", "generations")).first()
            : meta.find(Filters.eq("_id", "generations")).first();
    return doc == null ? 1L : doc.getLong("activeGeneration");
  }

  @Override
  public Optional<Long> activeShadowGeneration() {
    ClientSession session = activeSession.get();
    MongoCollection<Document> meta = db.getCollection("projection_meta");
    Document doc =
        session != null
            ? meta.find(session, Filters.eq("_id", "generations")).first()
            : meta.find(Filters.eq("_id", "generations")).first();
    if (doc == null) {
      return Optional.empty();
    }
    Long shadow = doc.getLong("activeShadowGeneration");
    Long active = doc.getLong("activeGeneration");
    if (shadow == null || (active != null && shadow <= active)) {
      return Optional.empty();
    }
    return Optional.of(shadow);
  }

  @Override
  public boolean markEventProcessedOnce(UUID eventId) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> inbox = db.getCollection("projection_inbox");
    Document doc =
        new Document("_id", eventId.toString()).append("processedAt", Instant.now().toString());
    try {
      if (session != null) {
        inbox.insertOne(session, doc);
      } else {
        inbox.insertOne(doc);
      }
      return true;
    } catch (MongoWriteException ex) {
      if (ex.getCode() == DUPLICATE_KEY_ERROR) {
        return false;
      }
      throw ex;
    }
  }

  @Override
  public void enqueueOutboxTask(ProjectionOutboxTask task) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_outbox_tasks");
    Document doc =
        new Document("_id", task.taskId())
            .append("status", "PENDING")
            .append("leaseOwner", "")
            .append("leaseUntilMs", 0L)
            .append("attempts", task.attempts())
            .append("occurredAt", task.occurredAt().toString())
            .append("payloadJson", toJson(task));
    try {
      if (session != null) {
        col.insertOne(session, doc);
      } else {
        col.insertOne(doc);
      }
    } catch (MongoWriteException ex) {
      if (ex.getCode() != DUPLICATE_KEY_ERROR) {
        throw ex;
      }
    }
  }

  @Override
  public List<ProjectionOutboxTask> claimPendingOutboxTasks(
      String ownerId, Instant now, int leaseSeconds, int limit) {
    MongoCollection<Document> col = db.getCollection("projection_outbox_tasks");
    long nowMs = now.toEpochMilli();
    long leaseUntilMs = now.plusSeconds(Math.max(5, leaseSeconds)).toEpochMilli();
    int cap = Math.max(1, limit);
    List<ProjectionOutboxTask> claimed = new ArrayList<>(cap);
    Bson filter =
        Filters.and(
            Filters.eq("status", "PENDING"),
            Filters.or(Filters.lte("leaseUntilMs", nowMs), Filters.eq("leaseOwner", ownerId)));
    FindOneAndUpdateOptions opts =
        new FindOneAndUpdateOptions()
            .sort(Sorts.ascending("occurredAt"))
            .returnDocument(ReturnDocument.AFTER);
    for (int i = 0; i < cap; i++) {
      Document doc =
          col.findOneAndUpdate(
              filter,
              Updates.combine(
                  Updates.set("leaseOwner", ownerId), Updates.set("leaseUntilMs", leaseUntilMs)),
              opts);
      if (doc == null) {
        break;
      }
      ProjectionOutboxTask base =
          fromJson(doc.getString("payloadJson"), ProjectionOutboxTask.class);
      int attempts = doc.getInteger("attempts", base.attempts());
      claimed.add(
          new ProjectionOutboxTask(
              base.taskId(),
              base.taskType(),
              base.targetKey(),
              base.version(),
              base.payloadJson(),
              base.bookingId(),
              base.streamSequence(),
              base.eventType(),
              base.occurredAt(),
              attempts));
    }
    return List.copyOf(claimed);
  }

  @Override
  public void markOutboxTaskCompleted(String taskId) {
    db.getCollection("projection_outbox_tasks")
        .updateOne(
            Filters.eq("_id", taskId),
            Updates.combine(Updates.set("status", "COMPLETED"), Updates.set("leaseUntilMs", 0L)));
  }

  @Override
  public void recordOutboxTaskFailure(
      String taskId, String errorMessage, Instant now, int maxAttempts) {
    String err = errorMessage == null ? "outbox task error" : errorMessage;
    if (err.length() > 512) {
      err = err.substring(0, 512);
    }
    MongoCollection<Document> col = db.getCollection("projection_outbox_tasks");
    Document updated =
        col.findOneAndUpdate(
            Filters.and(Filters.eq("_id", taskId), Filters.eq("status", "PENDING")),
            Updates.combine(
                Updates.inc("attempts", 1),
                Updates.set("leaseUntilMs", 0L),
                Updates.set("lastError", err),
                Updates.set("lastFailedAt", now.toString())),
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
    if (updated != null && updated.getInteger("attempts", 0) >= Math.max(1, maxAttempts)) {
      col.updateOne(
          Filters.and(Filters.eq("_id", taskId), Filters.eq("status", "PENDING")),
          Updates.set("status", "POISON"));
    }
  }

  @Override
  public boolean upsertEventListing(long generation, EventListingView listing) {
    MongoCollection<Document> col = db.getCollection("projection_events");
    String id = generation + ":" + listing.eventId();
    boolean pubVisible = "PUBLISHED".equalsIgnoreCase(listing.status());
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("eventId", listing.eventId().toString())
            .append("publiclyVisible", pubVisible)
            .append("sourceVersion", listing.sourceVersion())
            .append("payloadJson", toJson(listing));
    return conditionalMonotonicUpsert(col, id, "sourceVersion", listing.sourceVersion(), doc);
  }

  @Override
  public List<EventListingView> listPublicEvents(long generation) {
    List<EventListingView> out = new ArrayList<>();
    for (Document doc :
        db.getCollection("projection_events")
            .find(
                Filters.and(
                    Filters.eq("generation", generation), Filters.eq("publiclyVisible", true)))) {
      out.add(fromJson(doc.getString("payloadJson"), EventListingView.class));
    }
    return List.copyOf(out);
  }

  @Override
  public boolean upsertCampaign(long generation, CampaignProjectionView campaign) {
    Optional<Long> tombstone = findPrivacyTombstoneRevision(campaign.campaignId());
    if (tombstone.isPresent()
        && "PUBLIC".equalsIgnoreCase(campaign.visibility())
        && campaign.revision() <= tombstone.get()) {
      return false;
    }
    MongoCollection<Document> col = db.getCollection("projection_campaigns");
    String id = generation + ":" + campaign.campaignId();
    boolean isRestricted = "RESTRICTED".equalsIgnoreCase(campaign.visibility());
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("campaignId", campaign.campaignId().toString())
            .append("visibility", campaign.visibility())
            .append("revision", campaign.revision())
            .append("payloadJson", toJson(campaign));
    Bson casFilter =
        isRestricted
            ? Filters.and(
                Filters.eq("_id", id),
                Filters.or(
                    Filters.lt("revision", campaign.revision()),
                    Filters.and(
                        Filters.eq("revision", campaign.revision()),
                        Filters.ne("visibility", "RESTRICTED"))))
            : Filters.and(Filters.eq("_id", id), Filters.lt("revision", campaign.revision()));
    return conditionalUpsertWithFilter(col, id, casFilter, doc);
  }

  @Override
  public Optional<CampaignProjectionView> findCampaign(long generation, UUID campaignId) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_campaigns");
    Document doc =
        session != null
            ? col.find(session, Filters.eq("_id", generation + ":" + campaignId)).first()
            : col.find(Filters.eq("_id", generation + ":" + campaignId)).first();
    return doc == null
        ? Optional.empty()
        : Optional.of(fromJson(doc.getString("payloadJson"), CampaignProjectionView.class));
  }

  @Override
  public List<CampaignProjectionView> listPublicCampaigns(long generation) {
    Map<String, Long> tombstones = new HashMap<>();
    for (Document t : db.getCollection("projection_privacy_tombstones").find()) {
      tombstones.put(t.getString("_id"), t.getLong("revision"));
    }
    List<CampaignProjectionView> out = new ArrayList<>();
    for (Document doc :
        db.getCollection("projection_campaigns")
            .find(
                Filters.and(
                    Filters.eq("generation", generation), Filters.eq("visibility", "PUBLIC")))) {
      CampaignProjectionView view =
          fromJson(doc.getString("payloadJson"), CampaignProjectionView.class);
      Long tombRev = tombstones.get(view.campaignId().toString());
      if (tombRev == null || view.revision() > tombRev) {
        out.add(view);
      }
    }
    return List.copyOf(out);
  }

  @Override
  public void recordPrivacyTombstone(UUID campaignId, long revision, Instant purgedAt) {
    MongoCollection<Document> col = db.getCollection("projection_privacy_tombstones");
    String id = campaignId.toString();
    Document doc =
        new Document("_id", id)
            .append("revision", revision)
            .append("purgedAt", purgedAt.toString());
    conditionalMonotonicUpsert(col, id, "revision", revision, doc);
  }

  @Override
  public void clearPrivacyTombstoneIfSuperseded(UUID campaignId, long revision) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_privacy_tombstones");
    Bson filter =
        Filters.and(Filters.eq("_id", campaignId.toString()), Filters.lt("revision", revision));
    if (session != null) {
      col.deleteOne(session, filter);
    } else {
      col.deleteOne(filter);
    }
  }

  @Override
  public Optional<Long> findPrivacyTombstoneRevision(UUID campaignId) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_privacy_tombstones");
    Document doc =
        session != null
            ? col.find(session, Filters.eq("_id", campaignId.toString())).first()
            : col.find(Filters.eq("_id", campaignId.toString())).first();
    return doc == null ? Optional.empty() : Optional.of(doc.getLong("revision"));
  }

  @Override
  public boolean upsertOfferAvailability(long generation, OfferAvailabilityView availability) {
    MongoCollection<Document> col = db.getCollection("projection_availability");
    String id = generation + ":" + availability.performanceId() + ":" + availability.offerId();
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("performanceId", availability.performanceId().toString())
            .append("offerId", availability.offerId().toString())
            .append("sourceVersion", availability.sourceVersion())
            .append("payloadJson", toJson(availability));
    return conditionalMonotonicUpsert(col, id, "sourceVersion", availability.sourceVersion(), doc);
  }

  @Override
  public List<OfferAvailabilityView> listAvailabilityForPerformance(
      long generation, UUID performanceId) {
    List<OfferAvailabilityView> out = new ArrayList<>();
    for (Document doc :
        db.getCollection("projection_availability")
            .find(
                Filters.and(
                    Filters.eq("generation", generation),
                    Filters.eq("performanceId", performanceId.toString())))) {
      out.add(fromJson(doc.getString("payloadJson"), OfferAvailabilityView.class));
    }
    return List.copyOf(out);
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
    return executeAtomically(
        () ->
            recordBookingUpdateInternal(
                activeSession.get(),
                generation,
                bookingId,
                customerId,
                bookingStatus,
                paymentStatus,
                fulfillmentStatus,
                sourceVersion,
                eventType,
                payloadJson,
                occurredAt));
  }

  private BookingStreamEvent recordBookingUpdateInternal(
      ClientSession session,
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
    MongoCollection<Document> counters = db.getCollection("projection_booking_seq");
    FindOneAndUpdateOptions seqOpts =
        new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER);
    Document seqDoc =
        counters.findOneAndUpdate(
            session, Filters.eq("_id", bookingId.toString()), Updates.inc("seq", 1L), seqOpts);
    long nextSeq = seqDoc == null ? 1L : seqDoc.getLong("seq");

    BookingStreamEvent event =
        new BookingStreamEvent(nextSeq, bookingId, eventType, payloadJson, occurredAt);
    Document timelineDoc =
        new Document("_id", bookingId + ":" + nextSeq)
            .append("bookingId", bookingId.toString())
            .append("sequence", nextSeq)
            .append("payloadJson", toJson(event));
    db.getCollection("projection_booking_timeline").insertOne(session, timelineDoc);

    MongoCollection<Document> bookings = db.getCollection("projection_bookings");
    String bkKey = generation + ":" + bookingId;
    Document existing = bookings.find(session, Filters.eq("_id", bkKey)).first();
    if (existing == null || existing.getLong("sourceVersion") <= sourceVersion) {
      List<BookingStreamEvent> recent =
          listBookingEventsAfter(bookingId, Math.max(0L, nextSeq - 20L));
      if (recent.stream().noneMatch(e -> e.sequence() == nextSeq)) {
        List<BookingStreamEvent> appended = new ArrayList<>(recent);
        appended.add(event);
        recent = List.copyOf(appended);
      }
      BookingProjectionView view =
          new BookingProjectionView(
              bookingId,
              customerId,
              bookingStatus,
              paymentStatus,
              fulfillmentStatus,
              nextSeq,
              sourceVersion,
              occurredAt,
              recent);
      Document bkDoc =
          new Document("_id", bkKey)
              .append("generation", generation)
              .append("bookingId", bookingId.toString())
              .append("sourceVersion", sourceVersion)
              .append("payloadJson", toJson(view));
      bookings.replaceOne(
          session, Filters.eq("_id", bkKey), bkDoc, new ReplaceOptions().upsert(true));
    }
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
    ClientSession session = activeSession.get();
    MongoCollection<Document> bookings = db.getCollection("projection_bookings");
    String bkKey = generation + ":" + bookingId;
    Document existing =
        session != null
            ? bookings.find(session, Filters.eq("_id", bkKey)).first()
            : bookings.find(Filters.eq("_id", bkKey)).first();
    if (existing != null && existing.getLong("sourceVersion") > sourceVersion) {
      return;
    }
    List<BookingStreamEvent> recent =
        listBookingEventsAfter(bookingId, Math.max(0L, latestSequence - 20L));
    BookingProjectionView view =
        new BookingProjectionView(
            bookingId,
            customerId,
            bookingStatus,
            paymentStatus,
            fulfillmentStatus,
            latestSequence,
            sourceVersion,
            occurredAt,
            recent);
    Document bkDoc =
        new Document("_id", bkKey)
            .append("generation", generation)
            .append("bookingId", bookingId.toString())
            .append("sourceVersion", sourceVersion)
            .append("payloadJson", toJson(view));
    if (session != null) {
      bookings.replaceOne(
          session, Filters.eq("_id", bkKey), bkDoc, new ReplaceOptions().upsert(true));
    } else {
      bookings.replaceOne(Filters.eq("_id", bkKey), bkDoc, new ReplaceOptions().upsert(true));
    }
  }

  @Override
  public Optional<BookingProjectionView> findBookingProjection(long generation, UUID bookingId) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_bookings");
    Document doc =
        session != null
            ? col.find(session, Filters.eq("_id", generation + ":" + bookingId)).first()
            : col.find(Filters.eq("_id", generation + ":" + bookingId)).first();
    return doc == null
        ? Optional.empty()
        : Optional.of(fromJson(doc.getString("payloadJson"), BookingProjectionView.class));
  }

  @Override
  public List<BookingStreamEvent> listBookingEventsAfter(UUID bookingId, long afterSequence) {
    ClientSession session = activeSession.get();
    MongoCollection<Document> col = db.getCollection("projection_booking_timeline");
    Bson filter =
        Filters.and(
            Filters.eq("bookingId", bookingId.toString()), Filters.gt("sequence", afterSequence));
    Iterable<Document> iterable =
        session != null
            ? col.find(session, filter).sort(Sorts.ascending("sequence"))
            : col.find(filter).sort(Sorts.ascending("sequence"));
    List<BookingStreamEvent> out = new ArrayList<>();
    for (Document doc : iterable) {
      out.add(fromJson(doc.getString("payloadJson"), BookingStreamEvent.class));
    }
    return List.copyOf(out);
  }

  @Override
  public long allocateShadowGeneration() {
    MongoCollection<Document> meta = db.getCollection("projection_meta");
    Document updated =
        meta.findOneAndUpdate(
            Filters.eq("_id", "generations"),
            Updates.inc("nextShadowGeneration", 1L),
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));
    long shadowGen = updated == null ? 2L : updated.getLong("nextShadowGeneration");
    meta.updateOne(
        Filters.eq("_id", "generations"), Updates.set("activeShadowGeneration", shadowGen));
    return shadowGen;
  }

  @Override
  public void copyUnrebuiltCollections(long fromGeneration, long toGeneration) {
    MongoCollection<Document> availCol = db.getCollection("projection_availability");
    for (Document doc : availCol.find(Filters.eq("generation", fromGeneration))) {
      String perfId = doc.getString("performanceId");
      String offerId = doc.getString("offerId");
      String targetId = toGeneration + ":" + perfId + ":" + offerId;
      Document copy =
          new Document("_id", targetId)
              .append("generation", toGeneration)
              .append("performanceId", perfId)
              .append("offerId", offerId)
              .append("sourceVersion", doc.getLong("sourceVersion"))
              .append("payloadJson", doc.getString("payloadJson"));
      conditionalMonotonicUpsert(
          availCol, targetId, "sourceVersion", doc.getLong("sourceVersion"), copy);
    }
    MongoCollection<Document> bkCol = db.getCollection("projection_bookings");
    for (Document doc : bkCol.find(Filters.eq("generation", fromGeneration))) {
      String bookingId = doc.getString("bookingId");
      String targetId = toGeneration + ":" + bookingId;
      Document copy =
          new Document("_id", targetId)
              .append("generation", toGeneration)
              .append("bookingId", bookingId)
              .append("sourceVersion", doc.getLong("sourceVersion"))
              .append("payloadJson", doc.getString("payloadJson"));
      conditionalMonotonicUpsert(
          bkCol, targetId, "sourceVersion", doc.getLong("sourceVersion"), copy);
    }
  }

  @Override
  public void cutoverActiveGeneration(long shadowGeneration) {
    db.getCollection("projection_meta")
        .updateOne(
            Filters.and(
                Filters.eq("_id", "generations"), Filters.lt("activeGeneration", shadowGeneration)),
            Updates.combine(
                Updates.set("activeGeneration", shadowGeneration),
                Updates.unset("activeShadowGeneration")));
  }

  @Override
  public void abortShadowGeneration(long shadowGeneration) {
    db.getCollection("projection_meta")
        .updateOne(
            Filters.and(
                Filters.eq("_id", "generations"),
                Filters.eq("activeShadowGeneration", shadowGeneration)),
            Updates.unset("activeShadowGeneration"));
  }

  private boolean conditionalMonotonicUpsert(
      MongoCollection<Document> col,
      String id,
      String versionField,
      long newVersion,
      Document doc) {
    Bson casFilter = Filters.and(Filters.eq("_id", id), Filters.lt(versionField, newVersion));
    return conditionalUpsertWithFilter(col, id, casFilter, doc);
  }

  private boolean conditionalUpsertWithFilter(
      MongoCollection<Document> col, String id, Bson casFilter, Document doc) {
    ClientSession session = activeSession.get();
    long matched =
        session != null
            ? col.replaceOne(session, casFilter, doc).getMatchedCount()
            : col.replaceOne(casFilter, doc).getMatchedCount();
    if (matched > 0) {
      return true;
    }
    try {
      if (session != null) {
        col.insertOne(session, doc);
      } else {
        col.insertOne(doc);
      }
      return true;
    } catch (MongoWriteException ex) {
      if (ex.getCode() == DUPLICATE_KEY_ERROR) {
        long retryMatched =
            session != null
                ? col.replaceOne(session, casFilter, doc).getMatchedCount()
                : col.replaceOne(casFilter, doc).getMatchedCount();
        return retryMatched > 0;
      }
      throw ex;
    }
  }

  private String toJson(Object obj) {
    try {
      return objectMapper.writeValueAsString(obj);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed serializing Mongo projection document", ex);
    }
  }

  private <T> T fromJson(String json, Class<T> type) {
    try {
      return objectMapper.readValue(json, type);
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException("Failed deserializing Mongo projection document", ex);
    }
  }
}
