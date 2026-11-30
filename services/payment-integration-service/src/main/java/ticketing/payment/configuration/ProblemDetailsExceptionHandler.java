package ticketing.payment.configuration;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.payment.modules.payment.application.exceptions.PaymentProviderUnavailableException;
import ticketing.payment.modules.payment.application.exceptions.PaymentSessionNotFoundException;
import ticketing.payment.modules.payment.application.exceptions.WebhookVerificationException;
import ticketing.payment.modules.payment.domain.exceptions.PaymentDomainException;

@RestControllerAdvice
public class ProblemDetailsExceptionHandler {
  @ExceptionHandler({
    PaymentDomainException.class,
    WebhookVerificationException.class,
    IllegalArgumentException.class
  })
  ProblemDetail handleBadRequest(RuntimeException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
    pd.setTitle("Validation error");
    return pd;
  }

  @ExceptionHandler(PaymentSessionNotFoundException.class)
  ProblemDetail handleNotFound(PaymentSessionNotFoundException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    pd.setTitle("Resource not found");
    return pd;
  }

  @ExceptionHandler(PaymentProviderUnavailableException.class)
  ProblemDetail handleProviderUnavailable(PaymentProviderUnavailableException ex) {
    ProblemDetail pd =
        ProblemDetail.forStatusAndDetail(HttpStatus.NOT_IMPLEMENTED, ex.getMessage());
    pd.setTitle("Payment provider unavailable");
    return pd;
  }
}
