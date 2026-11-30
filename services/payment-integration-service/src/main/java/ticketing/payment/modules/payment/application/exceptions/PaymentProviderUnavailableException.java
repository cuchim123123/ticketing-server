package ticketing.payment.modules.payment.application.exceptions;

public final class PaymentProviderUnavailableException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PaymentProviderUnavailableException(String message) {
    super(message);
  }
}
