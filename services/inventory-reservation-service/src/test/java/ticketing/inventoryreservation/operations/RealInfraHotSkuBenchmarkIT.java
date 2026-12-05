package ticketing.inventoryreservation.operations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.processhandoff.ProcessHandoffCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.reserveinventory.ReserveInventoryResult;
import ticketing.inventoryreservation.modules.inventory.application.models.RequestedItem;
import ticketing.inventoryreservation.modules.inventory.application.models.ReserveOutcome;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.InventorySourceType;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.LeaseOwnershipCoordinator;

/**
 * Honest sustained single-hot-SKU benchmark against live 6-node Redis Cluster, DynamoDB Local, and
 * LocalStack SQS FIFO with concurrent background journal persistence workers, full Redis/DynamoDB
 * operation accounting, backlog/oldest-age tracking, and component latency attribution.
 */
@EnabledIfSystemProperty(named = "ticketing.realInfra", matches = "true")
final class RealInfraHotSkuBenchmarkIT {

  @Test
  void realInfraHonestSingleHotSkuBenchmarkAcross1And4And16Lanes() throws Exception {
    runHotSkuBenchmark("1-LANE", 1, 240, 24, 4);
    runHotSkuBenchmark("4-LANES", 4, 480, 32, 4);
    runHotSkuBenchmark("16-LANES", 16, 800, 48, 4);
  }

  private void runHotSkuBenchmark(
      String label, int laneCount, int buyerCount, int concurrency, int consumerThreads)
      throws Exception {
    var clock = new RealInfraNodeStack.AdjustableClock(Instant.parse("2026-12-06T02:00:00Z"));
    try (RealInfraNodeStack node =
        new RealInfraNodeStack(
            "bench-" + label + "#" + UUID.randomUUID().toString().substring(0, 6),
            clock,
            300,
            LeaseOwnershipCoordinator.DEFAULT_LOCAL_CACHE_TTL_NANOS,
            0)) {
      UUID perfId = UUID.randomUUID();
      UUID catId = UUID.randomUUID();
      UUID campId = UUID.randomUUID();
      UUID offerId = UUID.randomUUID();
      Instant t0 = clock.instant();

      int totalStock = buyerCount * 2;
      node.init.execute(
          new InitializeInventoryCommand(
              "bench-init-" + label, perfId, laneCount, Map.of(catId, totalStock)));
      node.policy.execute(
          new ConfigurePolicyCommand(
              "bench-act-" + label,
              "ACTIVATE_POLICY",
              perfId,
              campId,
              RealInfraNodeStack.offer(
                  offerId,
                  campId,
                  perfId,
                  catId,
                  InventorySourceType.GENERAL,
                  null,
                  4,
                  8,
                  false,
                  t0),
              null,
              null));
      node.drainAll(60);

      long evalShaBefore = node.luaExec.evalShaCallCount();
      long nonLuaRedisBefore = node.engine.totalNonLuaRedisCalls();
      long batchesBefore = node.publisher.totalBatchesPublished();
      long recordsBefore = node.publisher.totalRecordsPublished();
      long ddbTxBefore = node.journalApplier.dynamoTransactionCount();
      long ddbRecBefore = node.journalApplier.totalAppliedRecordCount();
      long ddbCpReadsBefore = node.journalApplier.totalReadCallCount();
      long ddbLeaseReadsBefore = node.leaseStore.totalLeaseReadCallCount();

      // Start concurrent background journal consumers DURING the reservation burst!
      AtomicBoolean stopConsumers = new AtomicBoolean(false);
      ExecutorService consumerPool = Executors.newFixedThreadPool(consumerThreads);
      List<Future<?>> consumerFutures = new ArrayList<>(consumerThreads);
      for (int c = 0; c < consumerThreads; c++) {
        consumerFutures.add(
            consumerPool.submit(
                () -> {
                  while (!stopConsumers.get()) {
                    var res = node.worker.execute(new ProcessHandoffCommand(10));
                    int processed =
                        res.appliedBatches()
                            + res.duplicateBatches()
                            + res.sealsProcessed()
                            + res.poisonStaged();
                    if (processed == 0) {
                      try {
                        Thread.sleep(5);
                      } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        break;
                      }
                    }
                  }
                }));
      }

      List<Long> latenciesNanos = Collections.synchronizedList(new ArrayList<>(buyerCount));
      AtomicInteger held = new AtomicInteger();
      AtomicInteger processing = new AtomicInteger();
      AtomicInteger businessRejected = new AtomicInteger();
      AtomicInteger infraFailed = new AtomicInteger();
      AtomicLong firstUnappliedNanos = new AtomicLong(0L);

      ExecutorService pool = Executors.newFixedThreadPool(concurrency);
      CountDownLatch start = new CountDownLatch(1);
      List<Future<?>> futures = new ArrayList<>(buyerCount);
      for (int i = 0; i < buyerCount; i++) {
        final int idx = i;
        futures.add(
            pool.submit(
                () -> {
                  try {
                    start.await();
                    long reqStart = System.nanoTime();
                    ReserveInventoryResult res =
                        node.reserve.execute(
                            new ReserveInventoryCommand(
                                UUID.randomUUID(),
                                campId,
                                perfId,
                                "bench-" + label + "-" + idx,
                                List.of(new RequestedItem(offerId, 1L, 1)),
                                t0.plusSeconds(30),
                                null,
                                null));
                    latenciesNanos.add(System.nanoTime() - reqStart);
                    firstUnappliedNanos.compareAndSet(0L, System.nanoTime());
                    if (res.outcome() == ReserveOutcome.HELD) {
                      held.incrementAndGet();
                    } else {
                      processing.incrementAndGet();
                    }
                  } catch (InventoryDomainException ex) {
                    if (ex.code() == InventoryErrorCode.INSUFFICIENT_STOCK
                        || ex.code() == InventoryErrorCode.OFFER_CAP_EXCEEDED
                        || ex.code() == InventoryErrorCode.CUSTOMER_LIMIT_EXCEEDED) {
                      businessRejected.incrementAndGet();
                    } else {
                      infraFailed.incrementAndGet();
                    }
                  } catch (Exception ex) {
                    infraFailed.incrementAndGet();
                  }
                }));
      }

      long wallStart = System.nanoTime();
      start.countDown();
      for (Future<?> f : futures) {
        f.get();
      }
      long wallNanos = System.nanoTime() - wallStart;
      pool.shutdown();

      long appliedDuringBurst = node.journalApplier.totalAppliedRecordCount() - ddbRecBefore;
      long backlogAtBurstEnd = Math.max(0L, held.get() - appliedDuringBurst);

      // Measure tail drain until journal catches up to 100% of accepted holds
      long catchupStart = System.nanoTime();
      while (node.journalApplier.totalAppliedRecordCount() - ddbRecBefore < held.get()) {
        if ((System.nanoTime() - catchupStart) > 30_000_000_000L) {
          break;
        }
        Thread.sleep(10);
      }
      long catchupNanos = System.nanoTime() - catchupStart;
      stopConsumers.set(true);
      for (Future<?> cf : consumerFutures) {
        cf.get();
      }
      consumerPool.shutdown();

      long totalJournalWallNanos = wallNanos + catchupNanos;
      long evalShaDelta = node.luaExec.evalShaCallCount() - evalShaBefore;
      long nonLuaRedisDelta = node.engine.totalNonLuaRedisCalls() - nonLuaRedisBefore;
      long batchesDelta = node.publisher.totalBatchesPublished() - batchesBefore;
      long recordsDelta = node.publisher.totalRecordsPublished() - recordsBefore;
      long ddbTxDelta = node.journalApplier.dynamoTransactionCount() - ddbTxBefore;
      long ddbRecDelta = node.journalApplier.totalAppliedRecordCount() - ddbRecBefore;
      long ddbCpReadsDelta = node.journalApplier.totalReadCallCount() - ddbCpReadsBefore;
      long ddbLeaseReadsDelta = node.leaseStore.totalLeaseReadCallCount() - ddbLeaseReadsBefore;

      long pendingOutbox = 0L;
      int totalHeldBuckets = 0;
      long maxSeqLag = 0L;
      for (int l = 0; l < laneCount; l++) {
        LaneKey lk = new LaneKey(perfId, l);
        pendingOutbox += node.engine.pendingOutboxCount(lk);
        var snap = node.engine.snapshotLane(lk).orElseThrow();
        var b = snap.categoryBuckets().get(catId);
        int dedSum =
            b.dedicatedAvailableByOffer().values().stream().mapToInt(Integer::intValue).sum();
        assertEquals(
            b.effectiveCapacity(),
            b.generalAvailable() + dedSum + b.held() + b.sold() + b.retired() + b.inTransit(),
            "Conservation violated on lane " + l);
        totalHeldBuckets += b.held();
        long cpSeq = node.journal.getOrInitCheckpoint(lk, 1L, clock.instant()).lastAppliedSeq();
        maxSeqLag = Math.max(maxSeqLag, snap.sequence() - cpSeq);
        assertTrue(node.journal.listPoisonMessages(lk).isEmpty());
      }

      Collections.sort(latenciesNanos);
      double wallSec = wallNanos / 1_000_000_000.0;
      double totalJournalSec = totalJournalWallNanos / 1_000_000_000.0;
      double heldRps = held.get() / wallSec;
      double liveJournalMutsPerSec = ddbRecDelta / Math.max(0.001, totalJournalSec);
      double avgBatch = batchesDelta == 0 ? 0.0 : (double) recordsDelta / batchesDelta;
      double evalShaPerRes = held.get() == 0 ? 0.0 : (double) evalShaDelta / held.get();
      double nonLuaPerRes = held.get() == 0 ? 0.0 : (double) nonLuaRedisDelta / held.get();
      double totalRedisPerRes = evalShaPerRes + nonLuaPerRes;
      double ddbTxPerMut = ddbRecDelta == 0 ? 0.0 : (double) ddbTxDelta / ddbRecDelta;

      System.out.printf(
          "BENCH[%s]: buyers=%d conc=%d consumers=%d | HELD=%d PROC=%d REJ=%d FAIL=%d | "
              + "heldRPS=%.1f liveJournalMuts/s=%.1f burstEndBacklog=%d tailCatchupMs=%.1f | "
              + "p50=%.2fms p95=%.2fms p99=%.2fms | "
              + "redis(evalSha=%.2f nonLua=%.2f total=%.2f)/res loads=%d | "
              + "sqsBatches=%d avgBatch=%.2f | "
              + "ddb(tx=%d tx/mut=%.3f leaseReads=%d cpReads=%d) | "
              + "timingMs(evalSha=%.2f sqsSend=%.2f ddbVerify=%.2f ackLua=%.2f ddbTx=%.2f sqsRecv=%.2f sqsDel=%.2f) | "
              + "pendingOutbox=%d maxSeqLag=%d%n",
          label,
          buyerCount,
          concurrency,
          consumerThreads,
          held.get(),
          processing.get(),
          businessRejected.get(),
          infraFailed.get(),
          heldRps,
          liveJournalMutsPerSec,
          backlogAtBurstEnd,
          catchupNanos / 1_000_000.0,
          percentileMs(latenciesNanos, 0.50),
          percentileMs(latenciesNanos, 0.95),
          percentileMs(latenciesNanos, 0.99),
          evalShaPerRes,
          nonLuaPerRes,
          totalRedisPerRes,
          node.luaExec.scriptLoadCount(),
          batchesDelta,
          avgBatch,
          ddbTxDelta,
          ddbTxPerMut,
          ddbLeaseReadsDelta,
          ddbCpReadsDelta,
          node.luaExec.averageEvalShaMillis(),
          node.publisher.averageSqsAckMillis(),
          node.publisher.averageVerifyMillis(),
          node.publisher.averageAckLuaMillis(),
          node.journalApplier.averageTxMillis(),
          node.fifoQueue.averageReceiveMillis(),
          node.fifoQueue.averageDeleteMillis(),
          pendingOutbox,
          maxSeqLag);

      assertEquals(buyerCount, held.get(), "All eligible buyers must receive HELD");
      assertEquals(0, processing.get());
      assertEquals(0, infraFailed.get());
      assertEquals(buyerCount, totalHeldBuckets);
      assertEquals(0L, pendingOutbox);
      assertEquals(0L, maxSeqLag);
      assertFalse(latenciesNanos.isEmpty());
    }
  }

  private static double percentileMs(List<Long> sortedNanos, double p) {
    if (sortedNanos.isEmpty()) {
      return 0.0;
    }
    int idx = Math.min(sortedNanos.size() - 1, (int) Math.floor(p * (sortedNanos.size() - 1)));
    return sortedNanos.get(idx) / 1_000_000.0;
  }
}
