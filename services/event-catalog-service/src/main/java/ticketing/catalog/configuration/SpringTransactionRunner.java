package ticketing.catalog.configuration;

import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class SpringTransactionRunner implements TransactionRunner {
  private final TransactionTemplate transactionTemplate;

  public SpringTransactionRunner(PlatformTransactionManager transactionManager) {
    Objects.requireNonNull(transactionManager, "transactionManager required");
    TransactionTemplate template = new TransactionTemplate(transactionManager);
    template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    this.transactionTemplate = template;
  }

  @Override
  public <T> T execute(Supplier<T> operation) {
    Objects.requireNonNull(operation, "operation required");
    return transactionTemplate.execute(status -> operation.get());
  }
}
