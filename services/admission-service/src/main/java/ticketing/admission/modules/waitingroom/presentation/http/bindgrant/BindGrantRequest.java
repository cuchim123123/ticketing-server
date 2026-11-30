package ticketing.admission.modules.waitingroom.presentation.http.bindgrant;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record BindGrantRequest(@NotNull UUID performanceId, @Min(0) int laneId) {}
