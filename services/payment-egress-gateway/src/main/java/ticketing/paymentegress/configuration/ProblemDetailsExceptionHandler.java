package ticketing.paymentegress.configuration;

import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;

@RestControllerAdvice
public final class ProblemDetailsExceptionHandler {
  @ExceptionHandler(EgressPolicyViolationException.class)
  public ProblemDetail handlePolicyViolation(EgressPolicyViolationException ex) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, ex.getMessage());
    pd.setType(URI.create("about:blank"));
    pd.setTitle("EGRESS_POLICY_VIOLATION");
    pd.setProperty("code", "EGRESS_POLICY_VIOLATION");
    return pd;
  }
}
