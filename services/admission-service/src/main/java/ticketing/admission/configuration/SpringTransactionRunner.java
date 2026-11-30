package ticketing.admission.configuration;

import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

public final class SpringTransactionRunner implements TransactionRunner {
  private final TransactionTemplate template;

  public SpringTransactionRunner(PlatformTransactionManager transactionManager) {
    this.template =
        new TransactionTemplate(
            Objects.requireNonNull(transactionManager, "transactionManager required"));
  }

  @Override
  public <T> T execute(Supplier<T> work) {
    Objects.requireNonNull(work, "work required");
    return template.execute(status -> work.get());
  }
}
