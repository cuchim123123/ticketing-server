package ticketing.payment.modules.payment.domain.exceptions;

public final class PaymentDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public PaymentDomainException(String message) {
    super(message);
  }
}
