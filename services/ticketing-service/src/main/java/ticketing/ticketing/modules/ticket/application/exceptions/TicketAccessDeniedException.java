package ticketing.ticketing.modules.ticket.application.exceptions;

public final class TicketAccessDeniedException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public TicketAccessDeniedException(String message) {
    super(message);
  }
}
