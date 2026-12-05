package ticketing.catalog.configuration;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.catalog.modules.event.application.exceptions.EventConflictException;
import ticketing.catalog.modules.event.application.exceptions.EventNotFoundException;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceConflictException;
import ticketing.catalog.modules.performance.application.exceptions.PerformanceNotFoundException;
import ticketing.catalog.modules.performance.application.exceptions.ReferenceNotFoundException;
import ticketing.catalog.modules.performance.domain.exceptions.PerformanceDomainException;
import ticketing.catalog.modules.venue.application.exceptions.VenueNotFoundException;
import ticketing.catalog.modules.venue.domain.exceptions.VenueDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler({
    VenueDomainException.class,
    EventDomainException.class,
    PerformanceDomainException.class,
    IllegalArgumentException.class
  })
  ProblemDetail handleBadRequest(RuntimeException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
    pd.setTitle("Validation error");
    return pd;
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  ProblemDetail handleBeanValidation(MethodArgumentNotValidException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Request validation failed");
    pd.setTitle("Validation error");
    return pd;
  }

  @ExceptionHandler({
    VenueNotFoundException.class,
    EventNotFoundException.class,
    PerformanceNotFoundException.class,
    ReferenceNotFoundException.class
  })
  ProblemDetail handleNotFound(RuntimeException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("Resource not found");
    return pd;
  }

  @ExceptionHandler({
    EventConflictException.class,
    PerformanceConflictException.class,
    DataIntegrityViolationException.class
  })
  ProblemDetail handleConflict(RuntimeException ex) {
    String detail =
        ex instanceof DataIntegrityViolationException
            ? "Schedule overlap or uniqueness constraint violated"
            : ex.getMessage();
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, detail);
    pd.setTitle("Conflict");
    return pd;
  }
}
