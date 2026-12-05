package ticketing.inventoryreservation.modules.inventory.infrastructure.workers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneGroupParallelRunnerPort;

/** Bounded thread-pool implementation executing distinct SQS FIFO lane groups in parallel. */
public final class BoundedLaneGroupParallelRunner
    implements LaneGroupParallelRunnerPort, AutoCloseable {
  private final ExecutorService executor;

  public BoundedLaneGroupParallelRunner(int threads) {
    int poolSize = Math.max(1, threads);
    AtomicInteger idx = new AtomicInteger(1);
    ThreadFactory tf =
        r -> {
          Thread t = new Thread(r, "inventory-lane-group-" + idx.getAndIncrement());
          t.setDaemon(true);
          return t;
        };
    this.executor =
        new ThreadPoolExecutor(
            poolSize,
            poolSize,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64),
            tf,
            new ThreadPoolExecutor.CallerRunsPolicy());
  }

  @Override
  public <T> List<T> runAll(List<Supplier<T>> tasks) {
    if (tasks.isEmpty()) {
      return List.of();
    }
    if (tasks.size() == 1) {
      return List.of(tasks.getFirst().get());
    }
    List<CompletableFuture<T>> futures = new ArrayList<>(tasks.size());
    for (Supplier<T> task : tasks) {
      futures.add(CompletableFuture.supplyAsync(task, executor));
    }
    List<T> results = new ArrayList<>(tasks.size());
    Throwable firstFailure = null;
    for (CompletableFuture<T> future : futures) {
      try {
        results.add(future.join());
      } catch (CompletionException ex) {
        if (firstFailure == null) {
          firstFailure = ex.getCause() != null ? ex.getCause() : ex;
        }
      }
    }
    if (firstFailure != null) {
      throw new IllegalStateException("Parallel lane group execution failed", firstFailure);
    }
    return results;
  }

  @Override
  public void close() {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }
}
