package ticketing.campaign.modules.campaign.infrastructure.messaging;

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
import ticketing.campaign.modules.campaign.application.commands.closecampaign.CloseCampaignHandler;
import ticketing.campaign.modules.campaign.application.commands.completecampaignactivation.CompleteCampaignActivationHandler;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.CampaignKafkaOutboxJpaEntity;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.JpaCampaignLifecycleAdapter;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxDeadLetterRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxGroupBarrierRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignInboxRetryStateRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignKafkaOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOfferRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxGroupCursorRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignOutboxRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataCampaignSchedulerLeaseRepository;
import ticketing.campaign.modules.campaign.infrastructure.persistence.postgres.SpringDataSalesCampaignRepository;
import ticketing.campaign.sharedkernel.transaction.TransactionRunner;

final class CampaignPass1MessagingAndContractTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC);

  @Test
  void routesCampaignKafkaEventsToDedicatedTableWithCanonicalFields() throws Exception {
    var outboxRepo = mock(SpringDataCampaignOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataCampaignOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataCampaignKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataCampaignKafkaOutboxCursorRepository.class);
    var inboxRepo = mock(SpringDataCampaignInboxRepository.class);
    var barrierRepo = mock(SpringDataCampaignBarrierRepository.class);

    UUID campId = UUID.randomUUID();
    when(kafkaCursorRepo.allocateNextSequence(eq(campId.toString()), any())).thenReturn(1L);

    JpaCampaignLifecycleAdapter adapter =
        new JpaCampaignLifecycleAdapter(
            outboxRepo, sqsCursorRepo, kafkaOutboxRepo, kafkaCursorRepo, inboxRepo, barrierRepo);
    adapter.enqueueOutbox(
        UUID.randomUUID(),
        "SalesCampaign",
        campId,
        1L,
        "CampaignActivated",
        "KAFKA",
        "campaign.events",
        campId.toString(),
        UUID.randomUUID(),
        UUID.randomUUID(),
        "{\"campaignId\":\"" + campId + "\",\"status\":\"ACTIVE\"}",
        FIXED_CLOCK.instant());

    ArgumentCaptor<CampaignKafkaOutboxJpaEntity> captor =
        ArgumentCaptor.forClass(CampaignKafkaOutboxJpaEntity.class);
    verify(kafkaOutboxRepo, times(1)).saveAndFlush(captor.capture());
    assertEquals("ticketing.campaign.events.v1", captor.getValue().getTopic());
    JsonNode json = new ObjectMapper().readTree(captor.getValue().getPayloadJson());
    assertEquals("CampaignActivated", json.get("eventType").asText());
    assertEquals(1L, json.get("sourceVersion").asLong());
    assertTrue(json.hasNonNull("occurredAt"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void failsClosedOnUnknownCampaignCommandAndReply() {
    var outboxRepo = mock(SpringDataCampaignOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataCampaignOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataCampaignKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataCampaignKafkaOutboxCursorRepository.class);
    var inboxRepo = mock(SpringDataCampaignInboxRepository.class);
    var barrierRepo = mock(SpringDataCampaignInboxGroupBarrierRepository.class);
    var retryRepo = mock(SpringDataCampaignInboxRetryStateRepository.class);
    var deadLetterRepo = mock(SpringDataCampaignInboxDeadLetterRepository.class);
    var leaseRepo = mock(SpringDataCampaignSchedulerLeaseRepository.class);
    var campaignRepo = mock(SpringDataSalesCampaignRepository.class);
    var offerRepo = mock(SpringDataCampaignOfferRepository.class);
    var completeHandler = mock(CompleteCampaignActivationHandler.class);
    var closeHandler = mock(CloseCampaignHandler.class);
    var sqs = mock(SqsClient.class);
    var kafka = mock(KafkaTemplate.class);

    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenAnswer(
            inv ->
                GetQueueUrlResponse.builder()
                    .queueUrl(
                        "http://sqs/" + inv.getArgument(0, GetQueueUrlRequest.class).queueName())
                    .build());
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);

    Message unknownCmd =
        Message.builder()
            .messageId("m-cmd")
            .receiptHandle("rh-cmd")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "camp-grp-1"))
            .body("{\"commandType\":\"MysteryCampaignOp\",\"payload\":{}}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(unknownCmd)).build());

    CampaignMessagingRuntimeWorker worker =
        new CampaignMessagingRuntimeWorker(
            false,
            false,
            outboxRepo,
            sqsCursorRepo,
            kafkaOutboxRepo,
            kafkaCursorRepo,
            inboxRepo,
            barrierRepo,
            retryRepo,
            deadLetterRepo,
            leaseRepo,
            campaignRepo,
            offerRepo,
            new ImmediateTxRunner(),
            completeHandler,
            closeHandler,
            sqs,
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "campaign-commands.fifo",
            "campaign-replies.fifo",
            "catalog-replies.fifo",
            "ticketing.campaign.events.v1");

    worker.pollCommands();
    verify(barrierRepo, times(1))
        .quarantineGroup(eq("camp-grp-1"), any(), eq("MysteryCampaignOp"), anyString(), any());
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }
  }
}
