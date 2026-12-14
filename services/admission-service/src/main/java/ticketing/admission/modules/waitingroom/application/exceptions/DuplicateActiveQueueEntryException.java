package ticketing.admission.modules.waitingroom.application.exceptions;

/** Raised when a concurrent join races on {@code uq_queue_entries_active}. */
public final class DuplicateActiveQueueEntryException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public DuplicateActiveQueueEntryException(String message, Throwable cause) {
    super(message, cause);
  }
}
