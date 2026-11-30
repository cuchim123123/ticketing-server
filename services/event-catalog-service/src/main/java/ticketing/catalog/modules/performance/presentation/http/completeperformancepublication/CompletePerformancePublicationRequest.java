package ticketing.catalog.modules.performance.presentation.http.completeperformancepublication;

import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record CompletePerformancePublicationRequest(
    @NotNull UUID messageId, UUID operationId, String producer) {}
