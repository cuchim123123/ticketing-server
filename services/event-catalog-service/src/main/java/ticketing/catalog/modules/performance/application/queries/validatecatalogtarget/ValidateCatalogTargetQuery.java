package ticketing.catalog.modules.performance.application.queries.validatecatalogtarget;

import java.util.UUID;

public record ValidateCatalogTargetQuery(UUID performanceId, UUID categoryId) {}
