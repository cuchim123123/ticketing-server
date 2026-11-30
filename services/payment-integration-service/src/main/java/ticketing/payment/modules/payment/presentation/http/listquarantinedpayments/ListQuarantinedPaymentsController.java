package ticketing.payment.modules.payment.presentation.http.listquarantinedpayments;

import java.util.Objects;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.queries.listquarantinedpayments.ListQuarantinedPaymentsHandler;
import ticketing.payment.modules.payment.application.queries.listquarantinedpayments.ListQuarantinedPaymentsQuery;

@RestController
public final class ListQuarantinedPaymentsController {
  private final ListQuarantinedPaymentsHandler handler;

  public ListQuarantinedPaymentsController(ListQuarantinedPaymentsHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/admin/payment-resolutions")
  public ListQuarantinedPaymentsResponse list() {
    return new ListQuarantinedPaymentsResponse(
        handler.handle(new ListQuarantinedPaymentsQuery()).resolutions());
  }
}
