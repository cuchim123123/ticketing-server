package ticketing.inventoryreservation.modules.inventory.infrastructure.publisher;

import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe publisher throughput and component latency accumulator. */
final class PublisherMetrics {
  private final AtomicLong totalBatchesPublished = new AtomicLong();
  private final AtomicLong totalRecordsPublished = new AtomicLong();
  private final AtomicLong totalPublishFailures = new AtomicLong();
  private final AtomicLong totalSqsLatencyNanos = new AtomicLong();
  private final AtomicLong totalVerifyLatencyNanos = new AtomicLong();
  private final AtomicLong totalAckLuaLatencyNanos = new AtomicLong();

  void recordSuccess(int recordCount, long sqsNanos, long verifyNanos, long ackLuaNanos) {
    totalBatchesPublished.incrementAndGet();
    totalRecordsPublished.addAndGet(recordCount);
    totalSqsLatencyNanos.addAndGet(sqsNanos);
    totalVerifyLatencyNanos.addAndGet(verifyNanos);
    totalAckLuaLatencyNanos.addAndGet(ackLuaNanos);
  }

  void recordFailure() {
    totalPublishFailures.incrementAndGet();
  }

  long totalBatchesPublished() {
    return totalBatchesPublished.get();
  }

  long totalRecordsPublished() {
    return totalRecordsPublished.get();
  }

  long totalPublishFailures() {
    return totalPublishFailures.get();
  }

  double averageBatchSize() {
    long b = totalBatchesPublished.get();
    return b == 0 ? 0.0 : (double) totalRecordsPublished.get() / b;
  }

  double averageSqsAckMillis() {
    long b = totalBatchesPublished.get();
    return b == 0 ? 0.0 : (totalSqsLatencyNanos.get() / 1_000_000.0) / b;
  }

  double averageVerifyMillis() {
    long b = totalBatchesPublished.get();
    return b == 0 ? 0.0 : (totalVerifyLatencyNanos.get() / 1_000_000.0) / b;
  }

  double averageAckLuaMillis() {
    long b = totalBatchesPublished.get();
    return b == 0 ? 0.0 : (totalAckLuaLatencyNanos.get() / 1_000_000.0) / b;
  }
}
