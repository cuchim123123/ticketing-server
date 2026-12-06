package ticketing.admission.modules.waitingroom.infrastructure.workers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import ticketing.admission.modules.waitingroom.application.commands.closewaitingroom.CloseWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.commands.expiregrants.ExpireGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.freezecohort.FreezeCohortHandler;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsCommand;
import ticketing.admission.modules.waitingroom.application.commands.issuegrants.IssueGrantsHandler;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomCommand;
import ticketing.admission.modules.waitingroom.application.commands.openwaitingroom.OpenWaitingRoomHandler;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.aggregates.WaitingRoom;
import ticketing.admission.modules.waitingroom.domain.entities.QueueEntry;
import ticketing.admission.modules.waitingroom.domain.policies.AdaptiveCapacityPolicy;
import ticketing.admission.modules.waitingroom.domain.valueobjects.CapacitySignals;
import ticketing.admission.modules.waitingroom.domain.valueobjects.QueueOrderPolicy;
import ticketing.admission.modules.waitingroom.infrastructure.observability.MicrometerAdmissionMetricsAdapter;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxDeadLetterRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxGroupBarrierRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionInboxRetryStateRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxCursorRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataAdmissionKafkaOutboxRepository;
import ticketing.admission.modules.waitingroom.infrastructure.persistence.postgres.SpringDataSchedulerLeaseRepository;
import ticketing.admission.modules.waitingroom.infrastructure.redis.RedisAdmissionAcceleratedReadPort;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

final class AdmissionPass1MessagingAndMetricsTest {
  private static final Clock FIXED_CLOCK =
      Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC);

  @Test
  void writesRealKafkaOutboxEventsAndIncrementsRealGrantAndSignalAgeMetrics() {
    WaitingRoomRepository repo = mock(WaitingRoomRepository.class);
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    var metrics = new MicrometerAdmissionMetricsAdapter(meters, FIXED_CLOCK);
    TransactionRunner tx = new ImmediateTxRunner();

    UUID campId = UUID.randomUUID();
    Instant now = FIXED_CLOCK.instant();
    when(repo.findRoom(campId)).thenReturn(Optional.empty());
    when(repo.saveRoom(any())).thenAnswer(inv -> inv.getArgument(0));

    OpenWaitingRoomHandler openHandler = new OpenWaitingRoomHandler(repo, tx, FIXED_CLOCK);
    openHandler.handle(
        new OpenWaitingRoomCommand(
            campId,
            "FIFO",
            now.minusSeconds(300),
            now.minusSeconds(60),
            now.plusSeconds(3600),
            120));
    verify(repo, times(1))
        .enqueueKafkaEvent(eq(campId), anyLong(), eq("WaitingRoomOpened"), anyString(), eq(now));

    WaitingRoom room =
        WaitingRoom.createOpen(
            campId,
            QueueOrderPolicy.FIFO,
            now.minusSeconds(300),
            now.minusSeconds(60),
            now.plusSeconds(3600),
            120,
            now);
    QueueEntry entry =
        new QueueEntry(
            UUID.randomUUID(),
            campId,
            UUID.randomUUID(),
            ticketing.admission.modules.waitingroom.domain.valueobjects.EntryStatus.WAITING,
            false,
            now,
            1L,
            0L,
            now);
    when(repo.findRoomForUpdate(campId)).thenReturn(Optional.of(room));
    when(repo.findWaitingEntriesOrdered(eq(campId), org.mockito.ArgumentMatchers.anyInt()))
        .thenReturn(List.of(entry));
    when(repo.saveGrant(any())).thenAnswer(inv -> inv.getArgument(0));

    IssueGrantsHandler issueHandler =
        new IssueGrantsHandler(
            repo,
            UUID::randomUUID,
            new AdaptiveCapacityPolicy(10, 2, 200, 500, 15, 250, 5),
            tx,
            FIXED_CLOCK,
            metrics);
    var res =
        issueHandler.handle(
            new IssueGrantsCommand(
                campId, new CapacitySignals(now.minusSeconds(7), 20L, 0L, 100, 0, false)));
    assertEquals(1, res.issuedCount());
    verify(repo, times(1))
        .enqueueKafkaEvent(
            eq(campId), anyLong(), eq("AdmissionGrantsIssued"), anyString(), eq(now));
    assertEquals(1.0, meters.counter("ticketing_admission_grants_issued").count());
    double signalAge =
        meters.find("ticketing_admission_capacity_signal_age_seconds").gauge().value();
    assertTrue(signalAge >= 7.0, "Capacity signal age gauge must reflect real observed timestamp");
  }

  @Test
  @SuppressWarnings("unchecked")
  void failsClosedOnUnknownAdmissionCommand() {
    var openHandler = mock(OpenWaitingRoomHandler.class);
    var freezeHandler = mock(FreezeCohortHandler.class);
    var issueHandler = mock(IssueGrantsHandler.class);
    var closeHandler = mock(CloseWaitingRoomHandler.class);
    var expireHandler = mock(ExpireGrantsHandler.class);
    var repo = mock(WaitingRoomRepository.class);
    var kafkaOutboxRepo = mock(SpringDataAdmissionKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataAdmissionKafkaOutboxCursorRepository.class);
    var leaseRepo = mock(SpringDataSchedulerLeaseRepository.class);
    var inboxRepo = mock(SpringDataAdmissionInboxRepository.class);
    var barrierRepo = mock(SpringDataAdmissionInboxGroupBarrierRepository.class);
    var retryRepo = mock(SpringDataAdmissionInboxRetryStateRepository.class);
    var deadLetterRepo = mock(SpringDataAdmissionInboxDeadLetterRepository.class);
    var redisReadPort = mock(RedisAdmissionAcceleratedReadPort.class);
    var sqs = mock(SqsClient.class);
    var kafka = mock(KafkaTemplate.class);

    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/admission-commands.fifo").build());
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);

    Message unknown =
        Message.builder()
            .messageId("m-unk")
            .receiptHandle("rh-unk")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "adm-grp-1"))
            .body("{\"commandType\":\"BogusAdmissionCommand\",\"payload\":{}}")
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(ReceiveMessageResponse.builder().messages(List.of(unknown)).build());

    AdmissionRuntimeWorkers worker =
        new AdmissionRuntimeWorkers(
            false,
            false,
            "adm-1",
            openHandler,
            freezeHandler,
            issueHandler,
            closeHandler,
            expireHandler,
            repo,
            kafkaOutboxRepo,
            kafkaCursorRepo,
            leaseRepo,
            inboxRepo,
            barrierRepo,
            retryRepo,
            deadLetterRepo,
            new ImmediateTxRunner(),
            redisReadPort,
            sqs,
            kafka,
            new ObjectMapper(),
            FIXED_CLOCK,
            "admission-commands.fifo",
            "catalog-replies.fifo",
            "campaign-replies.fifo",
            "ticketing.admission.events.v1");

    worker.pollCommands();
    verify(barrierRepo, times(1))
        .quarantineGroup(eq("adm-grp-1"), any(), eq("BogusAdmissionCommand"), anyString(), any());
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }

    @Override
    public void executeVoid(Runnable action) {
      action.run();
    }
  }
}
