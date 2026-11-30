package ticketing.catalog.modules.performance.application.commands.configureticketcategory;

import java.util.UUID;

public record ConfigureTicketCategoryCommand(
    UUID performanceId, String code, String name, int configuredCapacity) {}
