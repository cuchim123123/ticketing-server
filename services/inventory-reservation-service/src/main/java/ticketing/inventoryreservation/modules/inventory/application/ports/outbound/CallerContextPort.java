package ticketing.inventoryreservation.modules.inventory.application.ports.outbound;

import java.util.Optional;
import ticketing.inventoryreservation.modules.inventory.application.models.AuthenticatedCaller;

/** Exposes the verified caller associated with the current request context, if any. */
public interface CallerContextPort {
  Optional<AuthenticatedCaller> currentCaller();
}
