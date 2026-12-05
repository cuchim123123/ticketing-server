package ticketing.ticketing.configuration;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketAccessDeniedException;
import ticketing.ticketing.modules.ticket.application.exceptions.TicketNotFoundException;
import ticketing.ticketing.modules.ticket.domain.exceptions.TicketingDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler(TicketingDomainException.class)
  ProblemDetail handleDomain(TicketingDomainException ex) {
    HttpStatus status =
        "CANCELLATION_DEADLINE_PASSED".equals(ex.errorCode())
                || "TICKET_ALREADY_USED".equals(ex.errorCode())
                || "ISSUANCE_PAST_CHECKIN_CLOSE".equals(ex.errorCode())
                || "CREDENTIAL_UNAVAILABLE_BLOCKED".equals(ex.errorCode())
                || "CREDENTIAL_NOT_YET_AVAILABLE".equals(ex.errorCode())
                || "CHECKIN_WINDOW_CLOSED".equals(ex.errorCode())
                || "PERFORMANCE_GATE_CLOSED".equals(ex.errorCode())
            ? HttpStatus.CONFLICT
            : HttpStatus.BAD_REQUEST;
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, ex.getMessage());
    pd.setTitle(ex.errorCode());
    pd.setProperty("errorCode", ex.errorCode());
    return pd;
  }

  @ExceptionHandler({
    ObjectOptimisticLockingFailureException.class,
    DataIntegrityViolationException.class
  })
  ProblemDetail handleConflict(RuntimeException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.CONFLICT, "Concurrent ticketing state conflict; please retry");
    pd.setTitle("STATE_CONFLICT");
    return pd;
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Request validation failed");
    pd.setTitle("VALIDATION_ERROR");
    return pd;
  }

  @ExceptionHandler(TicketNotFoundException.class)
  ProblemDetail handleNotFound(TicketNotFoundException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("TICKET_NOT_FOUND");
    return pd;
  }

  @ExceptionHandler(TicketAccessDeniedException.class)
  ProblemDetail handleForbidden(TicketAccessDeniedException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, ex.getMessage());
    pd.setTitle("FORBIDDEN");
    return pd;
  }
}
