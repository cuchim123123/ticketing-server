package ticketing.paymentegress.modules.egress.domain.exceptions;

public final class EgressPolicyViolationException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public EgressPolicyViolationException(String message) {
    super(message);
  }
}
