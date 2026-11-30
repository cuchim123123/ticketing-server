package ticketing.ticketing.modules.ticket.presentation.http.blockbookingentitlement;

import jakarta.validation.Valid;
import java.util.Objects;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementCommand;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementHandler;
import ticketing.ticketing.modules.ticket.application.commands.blockbookingentitlement.BlockBookingEntitlementResult;

@RestController
public final class BlockBookingEntitlementController {
  private final BlockBookingEntitlementHandler handler;

  public BlockBookingEntitlementController(BlockBookingEntitlementHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/bookings/{bookingId}/block-entitlement")
  public ResponseEntity<BlockBookingEntitlementResponse> block(
      @PathVariable UUID bookingId, @Valid @RequestBody BlockBookingEntitlementRequest request) {
    BlockBookingEntitlementResult res =
        handler.handle(
            new BlockBookingEntitlementCommand(
                bookingId,
                request.performanceId(),
                request.customerId(),
                request.cancellationType(),
                request.reason(),
                request.operationId()));
    return ResponseEntity.ok(
        new BlockBookingEntitlementResponse(
            res.bookingId(),
            res.entitlementStatus(),
            res.preIssuanceTombstone(),
            res.blockedTicketCount(),
            res.updatedAt()));
  }
}
