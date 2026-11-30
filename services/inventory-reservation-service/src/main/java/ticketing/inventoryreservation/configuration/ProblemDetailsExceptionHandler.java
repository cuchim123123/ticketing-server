package ticketing.inventoryreservation.configuration;

import java.net.URI;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;

@RestControllerAdvice
public final class ProblemDetailsExceptionHandler {
  @ExceptionHandler(InventoryDomainException.class)
  public ProblemDetail handleDomain(InventoryDomainException ex) {
    HttpStatus status =
        switch (ex.code()) {
          case RESERVATION_NOT_FOUND -> HttpStatus.NOT_FOUND;
          case UNAUTHORIZED_OR_INELIGIBLE, PERMIT_REQUIRED_OR_INVALID -> HttpStatus.FORBIDDEN;
          case IDEMPOTENCY_CONFLICT,
              STALE_OFFER_VERSION,
              INSUFFICIENT_STOCK,
              OFFER_CAP_EXCEEDED,
              CUSTOMER_LIMIT_EXCEEDED,
              UNRESOLVED_RESERVATION_EXISTS,
              EXCLUSIVE_STATE_CONFLICT,
              SALES_WINDOW_CLOSED,
              CHECKOUT_EXCEEDS_CHECKIN_CLOSE ->
              HttpStatus.CONFLICT;
          case LANE_FRAGMENTED_OR_UNAVAILABLE, LANE_FENCED_OR_STALE_EPOCH ->
              HttpStatus.SERVICE_UNAVAILABLE;
          case CONSERVATION_VIOLATION -> HttpStatus.INTERNAL_SERVER_ERROR;
          case MISSING_RELEASE_PROOF, MISSING_SOURCE_DEBIT_PROOF, INVALID_REQUEST ->
              HttpStatus.UNPROCESSABLE_ENTITY;
        };
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, ex.getMessage());
    pd.setType(URI.create("about:blank"));
    pd.setTitle(ex.code().name());
    pd.setProperty("code", ex.code().name());
    return pd;
  }
}
