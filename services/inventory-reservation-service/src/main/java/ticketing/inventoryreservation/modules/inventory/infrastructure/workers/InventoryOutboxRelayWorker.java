package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ticketing.inventoryreservation.modules.inventory.application.models.OutboxEventRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;

/**
 * Durable DynamoDB integration outbox relay worker: publishes journaled domain events to Kafka with
 * awaited broker ACK, emits {@code MaterializeBooking} commands on {@code ReservationAccepted}
 * events, and marks outbox items published only after downstream delivery succeeds.
 */
final class InventoryOutboxRelayWorker {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryOutboxRelayWorker.class);
  private static final long KAFKA_ACK_TIMEOUT_SECONDS = 5L;

  private final InventoryJournalStorePort journalStore;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final SqsQueueEnvelopeSupport sqsSupport;
  private final ObjectMapper objectMapper;
  private final String bookingCommandsQueueName;
  private final String eventsTopic;

  InventoryOutboxRelayWorker(
      InventoryJournalStorePort journalStore,
      KafkaTemplate<String, String> kafkaTemplate,
      SqsQueueEnvelopeSupport sqsSupport,
      ObjectMapper objectMapper,
      String bookingCommandsQueueName,
      String eventsTopic) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate required");
    this.sqsSupport = Objects.requireNonNull(sqsSupport, "sqsSupport required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.bookingCommandsQueueName =
        Objects.requireNonNull(bookingCommandsQueueName, "bookingCommandsQueueName required");
    this.eventsTopic = Objects.requireNonNull(eventsTopic, "eventsTopic required");
  }

  void runRelayStep() {
    try {
      for (int round = 0; round < 10; round++) {
        List<OutboxEventRecord> unpublished = journalStore.listUnpublishedOutboxEvents(50);
        if (unpublished.isEmpty()) {
          break;
        }
        for (OutboxEventRecord rec : unpublished) {
          String envelopeJson = objectMapper.writeValueAsString(rec);
          kafkaTemplate
              .send(eventsTopic, rec.partitionKey(), envelopeJson)
              .get(KAFKA_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

          if ("ReservationAccepted".equals(rec.eventType())) {
            String matPayload = enrichMaterializePayload(rec.payloadJson());
            sqsSupport.sendFifoOrThrow(
                bookingCommandsQueueName,
                rec.aggregateId().toString(),
                "mat-" + rec.eventId(),
                sqsSupport.buildCommandJson(
                    "MaterializeBooking", matPayload, rec.eventId().toString()));
          }
          journalStore.markOutboxPublished(rec);
        }
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
    } catch (Throwable ex) {
      LOGGER.warn("DynamoDB outbox relay error (will retry): {}", ex.getMessage());
    }
  }

  private String enrichMaterializePayload(String snapshotJson) throws JsonProcessingException {
    JsonNode node = objectMapper.readTree(snapshotJson);
    Map<String, Object> flat = new LinkedHashMap<>();
    node.properties().forEach(e -> flat.put(e.getKey(), e.getValue()));
    JsonNode lines = node.path("lines");
    if (!lines.isArray() || lines.isEmpty()) {
      throw new IllegalStateException(
          "ReservationAccepted snapshot missing commercial lines: " + snapshotJson);
    }
    long totalAmountMinorUnits = 0L;
    String currency = null;
    for (JsonNode line : lines) {
      int qty = line.path("quantity").asInt(0);
      long unitPrice = line.path("unitPriceMinorUnits").asLong(-1L);
      String lineCurrency = line.path("currency").asText("");
      if (qty <= 0 || unitPrice < 0L || lineCurrency.isBlank()) {
        throw new IllegalStateException("Invalid commercial reservation line: " + line);
      }
      if (currency == null) {
        currency = lineCurrency;
      } else if (!currency.equals(lineCurrency)) {
        throw new IllegalStateException("Mixed currencies in reservation lines: " + lines);
      }
      totalAmountMinorUnits =
          Math.addExact(totalAmountMinorUnits, Math.multiplyExact((long) qty, unitPrice));
    }
    flat.put("totalAmountMinorUnits", totalAmountMinorUnits);
    flat.put("currency", currency);
    return objectMapper.writeValueAsString(flat);
  }
}
