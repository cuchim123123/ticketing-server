package ticketing.catalog.modules.event.application.commands.updateevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.event.application.exceptions.EventConflictException;
import ticketing.catalog.modules.event.application.exceptions.EventNotFoundException;
import ticketing.catalog.modules.event.application.ports.outbound.EventOutboxPort;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class UpdateEventHandler {
  private final EventRepository eventRepository;
  private final EventOutboxPort outboxPort;
  private final TransactionRunner transactions;
  private final Clock clock;

  public UpdateEventHandler(
      EventRepository eventRepository, TransactionRunner transactions, Clock clock) {
    this(eventRepository, null, transactions, clock);
  }

  public UpdateEventHandler(
      EventRepository eventRepository,
      EventOutboxPort outboxPort,
      TransactionRunner transactions,
      Clock clock) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
    this.outboxPort = outboxPort;
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public UpdateEventResult handle(UpdateEventCommand command) {
    Objects.requireNonNull(command, "command required");
    EventId eventId = new EventId(command.eventId());
    EventSlug newSlug = command.slug() == null ? null : EventSlug.of(command.slug());
    EventStatus newStatus = parseStatus(command.status());
    return transactions.execute(
        () -> {
          Event event =
              eventRepository
                  .findById(eventId)
                  .orElseThrow(
                      () -> new EventNotFoundException("Event not found: " + eventId.value()));
          if (newSlug != null && eventRepository.existsBySlugAndIdNot(newSlug, eventId)) {
            throw new EventConflictException("Event slug already exists: " + newSlug.value());
          }
          Instant now = clock.instant();
          event.update(newSlug, command.title(), command.description(), newStatus, now);
          Event saved = eventRepository.save(event);
          if (outboxPort != null) {
            outboxPort.recordEventLifecycle(saved, "EventUpdated", now);
          }
          return new UpdateEventResult(
              saved.id().value(),
              saved.slug().value(),
              saved.title(),
              saved.description(),
              saved.status().name(),
              saved.version(),
              saved.updatedAt());
        });
  }

  private static EventStatus parseStatus(String raw) {
    if (raw == null || raw.isBlank()) {
      return null;
    }
    try {
      return EventStatus.valueOf(raw.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      throw new EventDomainException("Invalid event status: " + raw);
    }
  }
}
