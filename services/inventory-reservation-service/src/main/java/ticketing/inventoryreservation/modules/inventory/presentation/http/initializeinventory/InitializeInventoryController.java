package ticketing.inventoryreservation.modules.inventory.presentation.http.initializeinventory;

import jakarta.validation.Valid;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.initializeinventory.InitializeInventoryResult;

@RestController
public final class InitializeInventoryController {
  private final InitializeInventoryHandler handler;

  public InitializeInventoryController(InitializeInventoryHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @PostMapping("/api/v1/internal/inventory/initialize")
  public ResponseEntity<InitializeInventoryResponse> initialize(
      @Valid @RequestBody InitializeInventoryRequest request) {
    InitializeInventoryResult res =
        handler.execute(
            new InitializeInventoryCommand(
                request.operationId(),
                request.performanceId(),
                request.laneCount(),
                request.configuredCapacityByCategory()));
    return ResponseEntity.ok(
        new InitializeInventoryResponse(
            res.operationId(), res.performanceId(), res.laneCount(), res.batchesHandedOff()));
  }
}
