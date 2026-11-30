package ticketing.ticketing.modules.ticket.domain.exceptions;

public final class TicketingDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final String errorCode;

  public TicketingDomainException(String errorCode, String message) {
    super(message);
    this.errorCode = errorCode;
  }

  public String errorCode() {
    return errorCode;
  }
}
