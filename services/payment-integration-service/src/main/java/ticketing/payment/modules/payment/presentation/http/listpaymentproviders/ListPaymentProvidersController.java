package ticketing.payment.modules.payment.presentation.http.listpaymentproviders;

import java.util.Objects;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersHandler;
import ticketing.payment.modules.payment.application.queries.listpaymentproviders.ListPaymentProvidersQuery;

@RestController
public final class ListPaymentProvidersController {
  private final ListPaymentProvidersHandler handler;

  public ListPaymentProvidersController(ListPaymentProvidersHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @GetMapping("/api/v1/payment-providers")
  public ListPaymentProvidersResponse list() {
    return new ListPaymentProvidersResponse(
        handler.handle(new ListPaymentProvidersQuery()).providers());
  }
}
