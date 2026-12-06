package ticketing.payment.modules.payment.infrastructure.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import ticketing.payment.modules.payment.application.commands.authorizesaferelease.AuthorizeSafeReleaseHandler;
import ticketing.payment.modules.payment.application.commands.closeinitiationgate.CloseInitiationGateHandler;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionCommand;
import ticketing.payment.modules.payment.application.commands.preparesession.PrepareSessionHandler;
import ticketing.payment.modules.payment.application.commands.reconcileattempt.ReconcileAttemptHandler;
import ticketing.payment.modules.payment.application.commands.requestrefund.RequestRefundHandler;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;
import ticketing.payment.modules.payment.domain.valueobjects.ProviderCode;
import ticketing.payment.modules.payment.infrastructure.observability.MicrometerPaymentMetricsAdapter;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.JpaPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentAttemptJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.PaymentSessionJpaEntity;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataClosureTombstoneRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentAttemptRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxDeadLetterRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxGroupBarrierRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentInboxRetryStateRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentKafkaOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxGroupCursorRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentOutboxRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentQuarantineRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSchedulerLeaseRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPaymentSessionRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataPerformancePaymentGateRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataRefundOperationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataReleaseAuthorizationRepository;
import ticketing.payment.modules.payment.infrastructure.persistence.postgres.SpringDataWebhookInboxRepository;
import ticketing.payment.sharedkernel.transaction.TransactionRunner;

final class PaymentPass1MessagingAndMetricsTest {

  @Test
  void concurrentDuplicateWebhookInsertIgnoreAllowsExactlyOneWithout500() throws Exception {
    Set<String> seen = ConcurrentHashMap.newKeySet();
    SpringDataWebhookInboxRepository webhookRepo = mock(SpringDataWebhookInboxRepository.class);
    when(webhookRepo.insertIgnore(any(), anyString(), anyString(), eq(true), anyString(), any()))
        .thenAnswer(
            inv -> {
              String key = inv.getArgument(1) + ":" + inv.getArgument(2);
              return seen.add(key) ? 1 : 0;
            });
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    JpaPaymentSessionRepository repo =
        new JpaPaymentSessionRepository(
            mock(SpringDataPaymentSessionRepository.class),
            mock(SpringDataPaymentAttemptRepository.class),
            mock(SpringDataClosureTombstoneRepository.class),
            mock(SpringDataPerformancePaymentGateRepository.class),
            webhookRepo,
            mock(SpringDataPaymentQuarantineRepository.class),
            mock(SpringDataRefundOperationRepository.class),
            mock(SpringDataReleaseAuthorizationRepository.class),
            mock(SpringDataPaymentOutboxRepository.class),
            mock(SpringDataPaymentOutboxGroupCursorRepository.class),
            mock(SpringDataPaymentKafkaOutboxRepository.class),
            mock(SpringDataPaymentKafkaOutboxCursorRepository.class),
            new MicrometerPaymentMetricsAdapter(meters),
            Clock.fixed(Instant.parse("2026-12-06T12:00:00Z"), ZoneOffset.UTC));

    ExecutorService pool = Executors.newFixedThreadPool(10);
    CountDownLatch ready = new CountDownLatch(10);
    CountDownLatch go = new CountDownLatch(1);
    AtomicInteger applied = new AtomicInteger();
    try {
      List<Future<?>> futures = new java.util.ArrayList<>();
      for (int i = 0; i < 10; i++) {
        futures.add(
            pool.submit(
                () -> {
                  ready.countDown();
                  go.await();
                  if (repo.recordWebhookInboxIfAbsent(
                      ProviderCode.of("stripe"), "evt_dup_1", true, "{}")) {
                    applied.incrementAndGet();
                  }
                  return null;
                }));
      }
      ready.await();
      go.countDown();
      for (Future<?> f : futures) {
        f.get();
      }
    } finally {
      pool.shutdownNow();
    }
    assertEquals(1, applied.get(), "AUD-03: Exactly 1 of 10 concurrent webhooks must apply");
  }

  @Test
  @SuppressWarnings("unchecked")
  void deduplicatesRedeliveredCommandByProducerEventIdAndStopsReconcilerAtLeaseDeadline() {
    var outboxRepo = mock(SpringDataPaymentOutboxRepository.class);
    var sqsCursorRepo = mock(SpringDataPaymentOutboxGroupCursorRepository.class);
    var kafkaOutboxRepo = mock(SpringDataPaymentKafkaOutboxRepository.class);
    var kafkaCursorRepo = mock(SpringDataPaymentKafkaOutboxCursorRepository.class);
    var inboxRepo = mock(SpringDataPaymentInboxRepository.class);
    var barrierRepo = mock(SpringDataPaymentInboxGroupBarrierRepository.class);
    var retryRepo = mock(SpringDataPaymentInboxRetryStateRepository.class);
    var deadLetterRepo = mock(SpringDataPaymentInboxDeadLetterRepository.class);
    var sessionRepo = mock(SpringDataPaymentSessionRepository.class);
    var attemptRepo = mock(SpringDataPaymentAttemptRepository.class);
    var refundRepo = mock(SpringDataRefundOperationRepository.class);
    var leaseRepo = mock(SpringDataPaymentSchedulerLeaseRepository.class);
    var paymentRepo = mock(PaymentSessionRepository.class);
    var prepHandler = mock(PrepareSessionHandler.class);
    var closeHandler = mock(CloseInitiationGateHandler.class);
    var releaseHandler = mock(AuthorizeSafeReleaseHandler.class);
    var refundHandler = mock(RequestRefundHandler.class);
    var reconcileHandler = mock(ReconcileAttemptHandler.class);
    var sqs = mock(SqsClient.class);
    var kafka = mock(KafkaTemplate.class);

    when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
        .thenReturn(
            GetQueueUrlResponse.builder().queueUrl("http://sqs/payment-commands.fifo").build());
    when(barrierRepo.isGroupQuarantined(anyString())).thenReturn(false);

    Set<UUID> seenInbox = ConcurrentHashMap.newKeySet();
    when(inboxRepo.insertIgnore(any(), anyString(), any(), anyString(), any()))
        .thenAnswer(inv -> seenInbox.add(inv.getArgument(0)) ? 1 : 0);

    UUID producerEventId = UUID.randomUUID();
    UUID bookingId = UUID.randomUUID();
    String body =
        "{\"eventId\":\""
            + producerEventId
            + "\",\"commandType\":\"PreparePaymentSession\",\"payload\":{\"bookingId\":\""
            + bookingId
            + "\",\"performanceId\":\""
            + UUID.randomUUID()
            + "\",\"customerId\":\""
            + UUID.randomUUID()
            + "\",\"amountMinorUnits\":500000,\"currency\":\"VND\"}}";
    // Same producer eventId arriving with TWO DIFFERENT SQS messageIds (e.g., redrive / redelivery)
    Message delivery1 =
        Message.builder()
            .messageId("sqs-msg-1")
            .receiptHandle("rh-1")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingId))
            .body(body)
            .build();
    Message delivery2 =
        Message.builder()
            .messageId("sqs-msg-2")
            .receiptHandle("rh-2")
            .attributes(Map.of(MessageSystemAttributeName.MESSAGE_GROUP_ID, "booking:" + bookingId))
            .body(body)
            .build();
    when(sqs.receiveMessage(any(ReceiveMessageRequest.class)))
        .thenReturn(
            ReceiveMessageResponse.builder().messages(List.of(delivery1, delivery2)).build());

    AtomicReference<Instant> currentNow =
        new AtomicReference<>(Instant.parse("2026-12-06T12:00:00Z"));
    Clock mutableClock =
        new Clock() {
          @Override
          public ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            return currentNow.get();
          }
        };

    PaymentMessagingRuntimeWorker worker =
        new PaymentMessagingRuntimeWorker(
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
            sessionRepo,
            attemptRepo,
            refundRepo,
            leaseRepo,
            paymentRepo,
            new ImmediateTxRunner(),
            prepHandler,
            closeHandler,
            releaseHandler,
            refundHandler,
            reconcileHandler,
            sqs,
            kafka,
            new ObjectMapper(),
            mutableClock,
            "payment-commands.fifo",
            "catalog-replies.fifo",
            "ticketing.payment.events.v1");

    worker.pollCommands();
    verify(prepHandler, times(1)).handle(any(PrepareSessionCommand.class));

    // AUD-06: Slow provider call advancing clock past leaseDeadline stops remaining attempts!
    when(leaseRepo.findByLeaseNameForUpdate("payment-reconciler")).thenReturn(Optional.empty());
    UUID sessId = UUID.randomUUID();
    PaymentAttemptJpaEntity att1 = mock(PaymentAttemptJpaEntity.class);
    when(att1.getId()).thenReturn(UUID.randomUUID());
    when(att1.getPaymentSessionId()).thenReturn(sessId);
    PaymentAttemptJpaEntity att2 = mock(PaymentAttemptJpaEntity.class);
    when(att2.getId()).thenReturn(UUID.randomUUID());
    when(att2.getPaymentSessionId()).thenReturn(sessId);
    PaymentSessionJpaEntity sess = mock(PaymentSessionJpaEntity.class);
    when(sess.getBookingId()).thenReturn(bookingId);
    when(sess.getInitiationGateStatus()).thenReturn("OPEN");
    when(sessionRepo.findById(sessId)).thenReturn(Optional.of(sess));
    when(attemptRepo.findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(any(), any()))
        .thenReturn(List.of(att1, att2));
    when(reconcileHandler.handle(any()))
        .thenAnswer(
            inv -> {
              // Simulate slow provider taking 22s (> 20s lease slice!)
              currentNow.set(currentNow.get().plusSeconds(22));
              return null;
            });

    worker.reconcileUnresolved();
    verify(reconcileHandler, times(1)).handle(any());
    verify(refundRepo, never())
        .findTop50ByStatusInAndUpdatedAtBeforeOrderByUpdatedAtAsc(any(), any());
  }

  @Test
  void recordsRealMicrometerMetricsWithoutFabrication() {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    MicrometerPaymentMetricsAdapter metrics = new MicrometerPaymentMetricsAdapter(meters);
    metrics.recordAttempt("stripe", "initiated");
    metrics.recordQuarantined();
    metrics.recordSafeReleaseAuthorized();
    metrics.recordRefundSucceeded("stripe");
    assertEquals(1.0, meters.counter("ticketing_payment_quarantined").count());
    assertEquals(1.0, meters.counter("ticketing_payment_safe_release_authorized").count());
    assertEquals(
        1.0,
        meters
            .counter("ticketing_payment_attempts", "provider", "stripe", "outcome", "initiated")
            .count());
    assertEquals(
        1.0, meters.counter("ticketing_payment_refunds_succeeded", "provider", "stripe").count());
    assertFalse(meters.getMeters().isEmpty());
    assertTrue(
        PaymentMessagingRuntimeWorker.deterministicProducerMessageId(
                "01950000-0000-7000-8000-000000000001", "Cmd", "op1", "sqs-1", "{}")
            .equals(
                PaymentMessagingRuntimeWorker.deterministicProducerMessageId(
                    "01950000-0000-7000-8000-000000000001", "Cmd", "op1", "sqs-2", "{}")));
  }

  private static final class ImmediateTxRunner implements TransactionRunner {
    @Override
    public <T> T execute(java.util.function.Supplier<T> action) {
      return action.get();
    }
  }
}
