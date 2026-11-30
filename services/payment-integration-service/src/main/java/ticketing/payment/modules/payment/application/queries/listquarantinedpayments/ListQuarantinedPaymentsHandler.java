package ticketing.payment.modules.payment.application.queries.listquarantinedpayments;

import java.util.Objects;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentSessionRepository;

public final class ListQuarantinedPaymentsHandler {
  private final PaymentSessionRepository repository;

  public ListQuarantinedPaymentsHandler(PaymentSessionRepository repository) {
    this.repository = Objects.requireNonNull(repository, "repository required");
  }

  public ListQuarantinedPaymentsResult handle(ListQuarantinedPaymentsQuery query) {
    Objects.requireNonNull(query, "query required");
    return new ListQuarantinedPaymentsResult(repository.listQuarantined());
  }
}
