package ticketing.projection.configuration;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionAccessDeniedException;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionNotFoundException;
import ticketing.projection.modules.readmodel.domain.exceptions.ProjectionDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler(ProjectionDomainException.class)
  ProblemDetail handleDomain(ProjectionDomainException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
    pd.setTitle(ex.errorCode());
    return pd;
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, "Request validation failed");
    pd.setTitle("VALIDATION_ERROR");
    return pd;
  }

  @ExceptionHandler(ProjectionNotFoundException.class)
  ProblemDetail handleNotFound(ProjectionNotFoundException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("NOT_FOUND");
    return pd;
  }

  @ExceptionHandler(ProjectionAccessDeniedException.class)
  ProblemDetail handleForbidden(ProjectionAccessDeniedException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, ex.getMessage());
    pd.setTitle("FORBIDDEN");
    return pd;
  }
}
