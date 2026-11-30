package ticketing.projection.modules.readmodel.infrastructure.mongo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.bson.Document;
import ticketing.projection.modules.readmodel.application.models.BookingProjectionView;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.models.CampaignProjectionView;
import ticketing.projection.modules.readmodel.application.models.EventListingView;
import ticketing.projection.modules.readmodel.application.models.OfferAvailabilityView;
import ticketing.projection.modules.readmodel.application.ports.outbound.ProjectionStorePort;

/**
 * Production MongoDB replica-set generation-fenced document store implementing {@link
 * ProjectionStorePort} with atomic generation cutover, durable inbox deduplication, privacy
 * tombstones, and monotonic source-version updates.
 */
public final class MongoGenerationProjectionStore implements ProjectionStorePort {
  private final MongoDatabase db;
  private final ObjectMapper objectMapper;

  public MongoGenerationProjectionStore(
      MongoClient mongoClient, String databaseName, ObjectMapper objectMapper) {
    this.db =
        Objects.requireNonNull(mongoClient, "mongoClient required")
            .getDatabase(Objects.requireNonNull(databaseName, "databaseName required"));
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    ensureMetaInitialized();
  }

  private void ensureMetaInitialized() {
    MongoCollection<Document> meta = db.getCollection("projection_meta");
    if (meta.find(Filters.eq("_id", "generations")).first() == null) {
      try {
        meta.insertOne(
            new Document("_id", "generations")
                .append("activeGeneration", 1L)
                .append("nextShadowGeneration", 2L));
      } catch (MongoWriteException ex) {
        if (ex.getCode() != 11000) {
          throw ex;
        }
      }
    }
  }

  @Override
  public long activeGeneration() {
    Document doc =
        db.getCollection("projection_meta").find(Filters.eq("_id", "generations")).first();
    return doc == null ? 1L : doc.getLong("activeGeneration");
  }

  @Override
  public boolean markEventProcessedOnce(UUID eventId) {
    try {
      db.getCollection("projection_inbox")
          .insertOne(
              new Document("_id", eventId.toString())
                  .append("processedAt", Instant.now().toString()));
      return true;
    } catch (MongoWriteException ex) {
      return false;
    }
  }

  @Override
  public boolean upsertEventListing(long generation, EventListingView listing) {
    MongoCollection<Document> col = db.getCollection("projection_events");
    String id = generation + ":" + listing.eventId();
    Document existing = col.find(Filters.eq("_id", id)).first();
    if (existing != null && existing.getLong("sourceVersion") >= listing.sourceVersion()) {
      return false;
    }
    boolean pubVisible = "PUBLISHED".equalsIgnoreCase(listing.status());
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("eventId", listing.eventId().toString())
            .append("publiclyVisible", pubVisible)
            .append("sourceVersion", listing.sourceVersion())
            .append("payloadJson", toJson(listing));
    col.replaceOne(Filters.eq("_id", id), doc, new ReplaceOptions().upsert(true));
    return true;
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
    MongoCollection<Document> col = db.getCollection("projection_campaigns");
    String id = generation + ":" + campaign.campaignId();
    Document existing = col.find(Filters.eq("_id", id)).first();
    if (existing != null && existing.getLong("revision") >= campaign.revision()) {
      return false;
    }
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("campaignId", campaign.campaignId().toString())
            .append("visibility", campaign.visibility())
            .append("revision", campaign.revision())
            .append("payloadJson", toJson(campaign));
    col.replaceOne(Filters.eq("_id", id), doc, new ReplaceOptions().upsert(true));
    return true;
  }

  @Override
  public Optional<CampaignProjectionView> findCampaign(long generation, UUID campaignId) {
    Document doc =
        db.getCollection("projection_campaigns")
            .find(Filters.eq("_id", generation + ":" + campaignId))
            .first();
    return doc == null
        ? Optional.empty()
        : Optional.of(fromJson(doc.getString("payloadJson"), CampaignProjectionView.class));
  }

  @Override
  public List<CampaignProjectionView> listPublicCampaigns(long generation) {
    List<CampaignProjectionView> out = new ArrayList<>();
    for (Document doc :
        db.getCollection("projection_campaigns")
            .find(
                Filters.and(
                    Filters.eq("generation", generation), Filters.eq("visibility", "PUBLIC")))) {
      out.add(fromJson(doc.getString("payloadJson"), CampaignProjectionView.class));
    }
    return List.copyOf(out);
  }

  @Override
  public void recordPrivacyTombstone(UUID campaignId, long revision, Instant purgedAt) {
    MongoCollection<Document> col = db.getCollection("projection_privacy_tombstones");
    String id = campaignId.toString();
    Document existing = col.find(Filters.eq("_id", id)).first();
    if (existing != null && existing.getLong("revision") >= revision) {
      return;
    }
    col.replaceOne(
        Filters.eq("_id", id),
        new Document("_id", id)
            .append("revision", revision)
            .append("purgedAt", purgedAt.toString()),
        new ReplaceOptions().upsert(true));
  }

  @Override
  public Optional<Long> findPrivacyTombstoneRevision(UUID campaignId) {
    Document doc =
        db.getCollection("projection_privacy_tombstones")
            .find(Filters.eq("_id", campaignId.toString()))
            .first();
    return doc == null ? Optional.empty() : Optional.of(doc.getLong("revision"));
  }

  @Override
  public boolean upsertOfferAvailability(long generation, OfferAvailabilityView availability) {
    MongoCollection<Document> col = db.getCollection("projection_availability");
    String id = generation + ":" + availability.performanceId() + ":" + availability.offerId();
    Document existing = col.find(Filters.eq("_id", id)).first();
    if (existing != null && existing.getLong("sourceVersion") >= availability.sourceVersion()) {
      return false;
    }
    Document doc =
        new Document("_id", id)
            .append("generation", generation)
            .append("performanceId", availability.performanceId().toString())
            .append("offerId", availability.offerId().toString())
            .append("sourceVersion", availability.sourceVersion())
            .append("payloadJson", toJson(availability));
    col.replaceOne(Filters.eq("_id", id), doc, new ReplaceOptions().upsert(true));
    return true;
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
  public synchronized BookingStreamEvent recordBookingUpdate(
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
    Document seqDoc =
        counters.findOneAndUpdate(
            Filters.eq("_id", bookingId.toString()),
            Updates.inc("seq", 1L),
            new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));
    long nextSeq = seqDoc == null ? 1L : seqDoc.getLong("seq");

    BookingStreamEvent event =
        new BookingStreamEvent(nextSeq, bookingId, eventType, payloadJson, occurredAt);
    db.getCollection("projection_booking_timeline")
        .insertOne(
            new Document("_id", bookingId + ":" + nextSeq)
                .append("bookingId", bookingId.toString())
                .append("sequence", nextSeq)
                .append("payloadJson", toJson(event)));

    MongoCollection<Document> bookings = db.getCollection("projection_bookings");
    String bkKey = generation + ":" + bookingId;
    Document existing = bookings.find(Filters.eq("_id", bkKey)).first();
    if (existing == null || existing.getLong("sourceVersion") <= sourceVersion) {
      List<BookingStreamEvent> recent =
          listBookingEventsAfter(bookingId, Math.max(0L, nextSeq - 20L));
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
      bookings.replaceOne(
          Filters.eq("_id", bkKey),
          new Document("_id", bkKey)
              .append("generation", generation)
              .append("bookingId", bookingId.toString())
              .append("sourceVersion", sourceVersion)
              .append("payloadJson", toJson(view)),
          new ReplaceOptions().upsert(true));
    }
    return event;
  }

  @Override
  public Optional<BookingProjectionView> findBookingProjection(long generation, UUID bookingId) {
    Document doc =
        db.getCollection("projection_bookings")
            .find(Filters.eq("_id", generation + ":" + bookingId))
            .first();
    return doc == null
        ? Optional.empty()
        : Optional.of(fromJson(doc.getString("payloadJson"), BookingProjectionView.class));
  }

  @Override
  public List<BookingStreamEvent> listBookingEventsAfter(UUID bookingId, long afterSequence) {
    List<BookingStreamEvent> out = new ArrayList<>();
    for (Document doc :
        db.getCollection("projection_booking_timeline")
            .find(
                Filters.and(
                    Filters.eq("bookingId", bookingId.toString()),
                    Filters.gt("sequence", afterSequence)))
            .sort(Sorts.ascending("sequence"))) {
      out.add(fromJson(doc.getString("payloadJson"), BookingStreamEvent.class));
    }
    return List.copyOf(out);
  }

  @Override
  public long allocateShadowGeneration() {
    Document updated =
        db.getCollection("projection_meta")
            .findOneAndUpdate(
                Filters.eq("_id", "generations"),
                Updates.inc("nextShadowGeneration", 1L),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));
    return updated == null ? 2L : updated.getLong("nextShadowGeneration");
  }

  @Override
  public void cutoverActiveGeneration(long shadowGeneration) {
    db.getCollection("projection_meta")
        .updateOne(
            Filters.and(
                Filters.eq("_id", "generations"), Filters.lt("activeGeneration", shadowGeneration)),
            Updates.set("activeGeneration", shadowGeneration));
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
