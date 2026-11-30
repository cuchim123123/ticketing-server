package ticketing.payment.modules.payment.application.exceptions;

public final class PaymentSessionNotFoundException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PaymentSessionNotFoundException(String message) {
    super(message);
  }
}
