package ticketing.payment.modules.payment.application.exceptions;

public final class PaymentAccessDeniedException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PaymentAccessDeniedException(String message) {
    super(message);
  }
}
