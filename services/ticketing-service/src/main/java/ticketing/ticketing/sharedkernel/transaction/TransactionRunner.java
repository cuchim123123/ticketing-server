package ticketing.ticketing.sharedkernel.transaction;

import java.util.function.Supplier;

public interface TransactionRunner {
  <T> T execute(Supplier<T> work);

  default void executeVoid(Runnable work) {
    execute(
        () -> {
          work.run();
          return null;
        });
  }
}
