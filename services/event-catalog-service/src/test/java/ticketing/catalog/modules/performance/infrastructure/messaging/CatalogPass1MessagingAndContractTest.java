package ticketing.catalog.modules.performance.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import ticketing.catalog.modules.performance.application.commands.completeperformancepublication.CompletePerformancePublicationHandler;
import ticketing.catalog.modules.performance.application.commands.recordcancellationbarrierack.RecordCancellationBarrierAckHandler;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.CatalogKafkaOutboxJpaEntity;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.JpaPerformanceLifecycleAdapter;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxDeadLetterRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxGroupBarrierRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogInboxRetryStateRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogKafkaOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxGroupCursorRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogOutboxRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataCatalogSchedulerLeaseRepository;
import ticketing.catalog.modules.performance.infrastructure.persistence.postgres.SpringDataPerformanceBarrierRepository;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

final class CatalogPass1MessagingAndContractTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC);

  @Test
  void enrichesPerformancePublishedWithRealEventSlugTitleAndMonotonicSourceVersion()
      throws Exception {
    var outboxRepo = mock(SpringDataCatalogOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataCatalogOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataCatalogKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataCatalogKafkaOutboxCursorRepository.class);
    var inboxRepo = mock(SpringDataCatalogInboxRepository.class);
    var barrierRepo = mock(SpringDataPerformanceBarrierRepository.class);

    UUID eventId = UUID.randomUUID();
    UUID perfId = UUID.randomUUID();
    when(kafkaCursorRepo.allocateNextSequence(eq(eventId.toString()), any())).thenReturn(2L);
    List<Object[]> meta = new ArrayList<>();
    meta.add(new Object[] {"midnight-rock-2026", "Midnight Rock 2026", "ACTIVE"});
    when(kafkaOutboxRepo.findEventMetadata(eventId)).thenReturn(meta);

    JpaPerformanceLifecycleAdapter adapter =
        new JpaPerformanceLifecycleAdapter(
            outboxRepo, sqsCursorRepo, kafkaOutboxRepo, kafkaCursorRepo, inboxRepo, barrierRepo);

    adapter.enqueueOutbox(
        UUID.randomUUID(),
        "Performance",
        perfId,
        1L,
        "PerformancePublished",
        "KAFKA",
        "catalog.events",
        perfId.toString(),
        UUID.randomUUID(),
        UUID.randomUUID(),
        "{\"performanceId\":\""
            + perfId
            + "\",\"eventId\":\""
            + eventId
            + "\",\"status\":\"PUBLISHED\"}",
        FIXED_CLOCK.instant());

    ArgumentCaptor<CatalogKafkaOutboxJpaEntity> captor =
        ArgumentCaptor.forClass(CatalogKafkaOutboxJpaEntity.class);
    verify(kafkaOutboxRepo, times(1)).saveAndFlush(captor.capture());
    CatalogKafkaOutboxJpaEntity saved = captor.getValue();
    assertEquals(eventId.toString(), saved.getPartitionKey());
    assertEquals("ticketing.catalog.events.v1", saved.getTopic());
    JsonNode json = new ObjectMapper().readTree(saved.getPayloadJson());
    assertEquals("PerformancePublished", json.get("eventType").asText());
    assertEquals("midnight-rock-2026", json.get("slug").asText());
    assertEquals("Midnight Rock 2026", json.get("title").asText());
    assertEquals(2L, json.get("sourceVersion").asLong());
    assertTrue(json.hasNonNull("occurredAt"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void failsClosedOnUnknownCatalogReplyAndCachesQueueUrl() {
    var outboxRepo = mock(SpringDataCatalogOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataCatalogOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataCatalogKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataCatalogKafkaOutboxCursorRepository.class);
    var barrierRepo = mock(SpringDataCatalogInboxGroupBarrierRepository.class);
    var retryRepo = mock(SpringDataCatalogInboxRetryStateRepository.class);
    var deadLetterRepo = mock(SpringDataCatalogInboxDeadLetterRepository.class);
    var leaseRepo = mock(SpringDataCatalogSchedulerLeaseRepository.class);
    var pubHandler = mock(CompletePerformancePublicationHandler.class);
    var cancelHandler = mock(RecordCancellationBarrierAckHandler.class);
    var sqs = mock(SqsClient.class);
    var kafka = mock(KafkaTemplate.class);

    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/catalog-replies.fifo").build());
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);

    UUID perfId = UUID.randomUUID();
    Message unknown =
        Message.builder()
            .messageId("m-unknown")
            .receiptHandle("rh-unknown")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, perfId.toString()))
            .body(
                "{\"replyType\":\"UnknownFutureAck\",\"aggregateId\":\""
                    + perfId
                    + "\",\"participant\":\"INVENTORY\",\"operationId\":\""
                    + UUID.randomUUID()
                    + "\"}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(unknown)).build());

    CatalogMessagingRuntimeWorker worker =
        new CatalogMessagingRuntimeWorker(
            false,
            false,
            outboxRepo,
            sqsCursorRepo,
            kafkaOutboxRepo,
            kafkaCursorRepo,
            barrierRepo,
            retryRepo,
            deadLetterRepo,
            leaseRepo,
            new ImmediateTxRunner(),
            pubHandler,
            cancelHandler,
            sqs,
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "catalog-replies.fifo",
            "ticketing.catalog.events.v1");

    worker.pollReplies();
    worker.pollReplies();

    verify(barrierRepo, times(2))
        .quarantineGroup(eq(perfId.toString()), any(), eq("UnknownFutureAck"), anyString(), any());
    // Queue URL for catalog-replies.fifo fetched only once (cached across polls)
    verify(sqs, times(1))
        .getQueueUrl(GetQueueUrlRequest.builder().queueName("catalog-replies.fifo").build());
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }
  }
}
