package ticketing.identity.configuration;

import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ticketing.identity.sharedkernel.transaction.TransactionRunner;

public final class SpringTransactionRunner implements TransactionRunner {
  private final TransactionTemplate transactionTemplate;

  public SpringTransactionRunner(PlatformTransactionManager transactionManager) {
    Objects.requireNonNull(transactionManager, "transactionManager must not be null");
    TransactionTemplate template = new TransactionTemplate(transactionManager);
    template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    this.transactionTemplate = template;
  }

  @Override
  public <T> T execute(Supplier<T> operation) {
    Objects.requireNonNull(operation, "operation must not be null");
    return transactionTemplate.execute(status -> operation.get());
  }
}
