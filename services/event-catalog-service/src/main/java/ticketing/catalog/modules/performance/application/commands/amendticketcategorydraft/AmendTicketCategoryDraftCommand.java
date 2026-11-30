package ticketing.catalog.modules.performance.application.commands.amendticketcategorydraft;

import java.util.UUID;

public record AmendTicketCategoryDraftCommand(
    UUID categoryId, String name, Integer configuredCapacity, String status) {}
