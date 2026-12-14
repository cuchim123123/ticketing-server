package ticketing.admission.configuration;

import java.net.URI;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;

@RestControllerAdvice
public final class ProblemDetailsExceptionHandler {
  @ExceptionHandler(AdmissionDomainException.class)
  public ProblemDetail handleDomain(AdmissionDomainException ex) {
    HttpStatus status =
        switch (ex.code()) {
          case "ROOM_NOT_FOUND", "QUEUE_ENTRY_NOT_FOUND", "GRANT_NOT_FOUND" -> HttpStatus.NOT_FOUND;
          case "FORBIDDEN_GRANT", "RESTRICTED_CAMPAIGN_FORBIDDEN" -> HttpStatus.FORBIDDEN;
          default -> HttpStatus.CONFLICT;
        };
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, ex.getMessage());
    pd.setType(URI.create("about:blank"));
    pd.setTitle(ex.code());
    pd.setProperty("code", ex.code());
    return pd;
  }

  @ExceptionHandler({
    ObjectOptimisticLockingFailureException.class,
    DataIntegrityViolationException.class
  })
  public ProblemDetail handleConflict(RuntimeException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.CONFLICT, "Concurrent modification or constraint conflict");
    pd.setType(URI.create("about:blank"));
    pd.setTitle("CONFLICT");
    pd.setProperty("code", "CONFLICT");
    return pd;
  }
}
