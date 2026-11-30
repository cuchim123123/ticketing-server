package ticketing.projection.modules.readmodel.application.commands.applyavailabilitysnapshot;

import java.util.UUID;

public record ApplyAvailabilitySnapshotResult(
    UUID performanceId,
    UUID offerId,
    int computedAvailableQuantity,
    boolean applied,
    boolean publicSnapshotUpdated) {}
