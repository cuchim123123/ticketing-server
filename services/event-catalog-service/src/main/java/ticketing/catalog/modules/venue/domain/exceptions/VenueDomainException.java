package ticketing.catalog.modules.venue.domain.exceptions;

public final class VenueDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public VenueDomainException(String message) {
    super(message);
  }
}
