package ticketing.admission.modules.waitingroom.domain.exceptions;

public final class AdmissionDomainException extends RuntimeException {
  private static final long serialVersionUID = 1L;
  private final String code;

  public AdmissionDomainException(String code, String message) {
    super(message);
    this.code = code;
  }

  public String code() {
    return code;
  }
}
