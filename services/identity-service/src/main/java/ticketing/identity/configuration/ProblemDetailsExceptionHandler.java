package ticketing.identity.configuration;

import java.net.URI;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.identity.modules.account.application.exceptions.EmailAlreadyRegisteredException;
import ticketing.identity.modules.account.application.exceptions.InvalidCredentialsException;
import ticketing.identity.modules.account.application.exceptions.InvalidSessionException;
import ticketing.identity.modules.account.application.exceptions.UserNotFoundException;
import ticketing.identity.modules.account.domain.exceptions.IdentityDomainException;
import ticketing.identity.modules.customergroup.application.exceptions.CustomerGroupNotFoundException;
import ticketing.identity.modules.customergroup.application.exceptions.DuplicateCustomerGroupNameException;
import ticketing.identity.modules.customergroup.application.exceptions.GroupMemberUserNotFoundException;
import ticketing.identity.modules.customergroup.domain.exceptions.CustomerGroupDomainException;

@RestControllerAdvice
public final class ProblemDetailsExceptionHandler {

  @ExceptionHandler({
    EmailAlreadyRegisteredException.class,
    DuplicateCustomerGroupNameException.class,
    DataIntegrityViolationException.class
  })
  public ProblemDetail handleConflict(RuntimeException ex) {
    String detail =
        ex instanceof DataIntegrityViolationException
            ? "Resource already exists or violates uniqueness constraint"
            : ex.getMessage();
    return problem(HttpStatus.CONFLICT, "CONFLICT", detail);
  }

  @ExceptionHandler({InvalidCredentialsException.class, InvalidSessionException.class})
  public ProblemDetail handleUnauthorized(RuntimeException ex) {
    return problem(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", ex.getMessage());
  }

  @ExceptionHandler({
    UserNotFoundException.class,
    CustomerGroupNotFoundException.class,
    GroupMemberUserNotFoundException.class
  })
  public ProblemDetail handleNotFound(RuntimeException ex) {
    return problem(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage());
  }

  @ExceptionHandler({IdentityDomainException.class, CustomerGroupDomainException.class})
  public ProblemDetail handleSemanticValidation(RuntimeException ex) {
    return problem(HttpStatus.UNPROCESSABLE_ENTITY, "SEMANTIC_VALIDATION_ERROR", ex.getMessage());
  }

  @ExceptionHandler(MethodArgumentNotValidException.class)
  public ProblemDetail handleBeanValidation(MethodArgumentNotValidException ex) {
    return problem(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Request validation failed");
  }

  private static ProblemDetail problem(HttpStatus status, String code, String detail) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
    pd.setType(URI.create("urn:ticketing:problem:" + code));
    pd.setProperty("code", code);
    return pd;
  }
}
