package ticketing.catalog.modules.performance.presentation.http.initiateperformancecancellation;

import java.util.UUID;

public record InitiatePerformanceCancellationRequest(String reason, UUID operationId) {}
