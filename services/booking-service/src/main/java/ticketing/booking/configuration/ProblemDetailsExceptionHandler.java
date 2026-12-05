package ticketing.booking.configuration;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.booking.modules.booking.application.exceptions.BookingAccessDeniedException;
import ticketing.booking.modules.booking.application.exceptions.BookingNotFoundException;
import ticketing.booking.modules.booking.domain.exceptions.BookingDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler(BookingDomainException.class)
  ProblemDetail handleDomain(BookingDomainException ex) {
    HttpStatus status =
        "NO_SHOW_NON_REFUNDABLE".equals(ex.errorCode())
                || "CHECKOUT_NOT_ALLOWED".equals(ex.errorCode())
                || "CANCELLATION_WINDOW_CLOSED".equals(ex.errorCode())
                || "CANNOT_RELEASE_PAID_BOOKING".equals(ex.errorCode())
            ? HttpStatus.CONFLICT
            : HttpStatus.BAD_REQUEST;
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, ex.getMessage());
    pd.setTitle(ex.errorCode());
    pd.setProperty("errorCode", ex.errorCode());
    return pd;
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Request validation failed");
    pd.setTitle("VALIDATION_ERROR");
    return pd;
  }

  @ExceptionHandler(BookingNotFoundException.class)
  ProblemDetail handleNotFound(BookingNotFoundException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("BOOKING_NOT_FOUND");
    return pd;
  }

  @ExceptionHandler(BookingAccessDeniedException.class)
  ProblemDetail handleForbidden(BookingAccessDeniedException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, ex.getMessage());
    pd.setTitle("FORBIDDEN");
    return pd;
  }

  @ExceptionHandler({
    ObjectOptimisticLockingFailureException.class,
    DataIntegrityViolationException.class
  })
  ProblemDetail handleConflict(RuntimeException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(
            HttpStatus.CONFLICT, "Concurrent modification or constraint conflict");
    pd.setTitle("CONFLICT");
    return pd;
  }
}
