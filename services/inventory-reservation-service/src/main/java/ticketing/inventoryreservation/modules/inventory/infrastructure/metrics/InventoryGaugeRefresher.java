package ticketing.inventoryreservation.modules.inventory.infrastructure.metrics;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ticketing.inventoryreservation.modules.inventory.application.models.PoisonRecord;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLifecycleState;

/**
 * Background snapshot refresher for inventory control-plane gauges so Prometheus scrapes never
 * execute live DynamoDB Scan/Query calls on the HTTP scrape thread (AUD-13).
 */
public final class InventoryGaugeRefresher {
  private static final Logger LOGGER = LoggerFactory.getLogger(InventoryGaugeRefresher.class);
  private static final long REFRESH_INTERVAL_SECONDS = 15L;

  public record GaugeSnapshot(
      long lanesQuarantined, long poisonStagingRecords, long sequenceGapCount) {}

  private final InventoryJournalStorePort journalStore;
  private final AtomicReference<GaugeSnapshot> snapshot =
      new AtomicReference<>(new GaugeSnapshot(0L, 0L, 0L));
  private final ScheduledThreadPoolExecutor executor;

  public InventoryGaugeRefresher(InventoryJournalStorePort journalStore) {
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.executor = new ScheduledThreadPoolExecutor(1, new RefresherThreadFactory());
    this.executor.setRemoveOnCancelPolicy(true);
  }

  @PostConstruct
  public void start() {
    executor.scheduleWithFixedDelay(
        this::refreshSafely, 0L, REFRESH_INTERVAL_SECONDS, TimeUnit.SECONDS);
  }

  @PreDestroy
  public void stop() {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(5L, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }

  public void refreshSafely() {
    try {
      refreshNow();
    } catch (RuntimeException ex) {
      LOGGER.debug("Inventory gauge snapshot refresh failed: {}", ex.getMessage());
    }
  }

  public void refreshNow() {
    List<LaneLease> leases = journalStore.listAllLeases();
    long quarantined = 0L;
    long poisonTotal = 0L;
    long gapTotal = 0L;
    for (LaneLease lease : leases) {
      if (lease.state() == LaneLifecycleState.QUARANTINED) {
        quarantined++;
      }
      List<PoisonRecord> poisons = journalStore.listPoisonMessages(lease.laneKey());
      poisonTotal += poisons.size();
      for (PoisonRecord poison : poisons) {
        if (poison.reason() != null && poison.reason().contains("GAP")) {
          gapTotal++;
        }
      }
    }
    snapshot.set(new GaugeSnapshot(quarantined, poisonTotal, gapTotal));
  }

  public long lanesQuarantined() {
    return snapshot.get().lanesQuarantined();
  }

  public long poisonStagingRecords() {
    return snapshot.get().poisonStagingRecords();
  }

  public long sequenceGapCount() {
    return snapshot.get().sequenceGapCount();
  }

  private static final class RefresherThreadFactory implements ThreadFactory {
    @Override
    public Thread newThread(Runnable runnable) {
      Thread t = new Thread(runnable, "inventory-gauge-refresher");
      t.setDaemon(true);
      return t;
    }
  }
}
