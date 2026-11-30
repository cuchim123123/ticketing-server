package ticketing.projection.modules.readmodel.presentation.http.applyavailabilitysnapshot;

import java.util.UUID;

public record ApplyAvailabilitySnapshotResponse(
    UUID performanceId,
    UUID offerId,
    int computedAvailableQuantity,
    boolean applied,
    boolean publicSnapshotUpdated) {}
