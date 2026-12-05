package ticketing.campaign.configuration;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.campaign.modules.campaign.application.exceptions.CampaignNotFoundException;
import ticketing.campaign.modules.campaign.domain.exceptions.CampaignDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler({CampaignDomainException.class, IllegalArgumentException.class})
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

  @ExceptionHandler(CampaignNotFoundException.class)
  ProblemDetail handleNotFound(CampaignNotFoundException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("Resource not found");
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
    pd.setTitle("Conflict");
    return pd;
  }
}
