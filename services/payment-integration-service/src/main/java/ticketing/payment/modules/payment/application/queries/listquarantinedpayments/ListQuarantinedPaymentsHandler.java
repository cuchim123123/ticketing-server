package ticketing.payment.modules.payment.application.queries.listquarantinedpayments;

import java.util.Objects;
import ticketing.payment.modules.payment.application.ports.outbound.PaymentReadPort;

public final class ListQuarantinedPaymentsHandler {
  private final PaymentReadPort readPort;

  public ListQuarantinedPaymentsHandler(PaymentReadPort readPort) {
    this.readPort = Objects.requireNonNull(readPort, "readPort required");
  }

  public ListQuarantinedPaymentsResult handle(ListQuarantinedPaymentsQuery query) {
    Objects.requireNonNull(query, "query required");
    return new ListQuarantinedPaymentsResult(readPort.listQuarantined());
  }
}
