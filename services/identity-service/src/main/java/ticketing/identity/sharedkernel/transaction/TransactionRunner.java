package ticketing.identity.sharedkernel.transaction;

import java.util.function.Supplier;

public interface TransactionRunner {
  <T> T execute(Supplier<T> operation);

  default void run(Runnable operation) {
    execute(
        () -> {
          operation.run();
          return null;
        });
  }
}
