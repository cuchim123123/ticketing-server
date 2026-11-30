package ticketing.catalog.modules.event.application.commands.updateevent;

import java.time.Clock;
import java.util.Locale;
import java.util.Objects;
import ticketing.catalog.modules.event.application.exceptions.EventConflictException;
import ticketing.catalog.modules.event.application.exceptions.EventNotFoundException;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.exceptions.EventDomainException;
import ticketing.catalog.modules.event.domain.valueobjects.EventId;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.modules.event.domain.valueobjects.EventStatus;

public final class UpdateEventHandler {
  private final EventRepository eventRepository;
  private final Clock clock;

  public UpdateEventHandler(EventRepository eventRepository, Clock clock) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public UpdateEventResult handle(UpdateEventCommand command) {
    Objects.requireNonNull(command, "command required");
    EventId eventId = new EventId(command.eventId());
    Event event =
        eventRepository
            .findById(eventId)
            .orElseThrow(() -> new EventNotFoundException("Event not found: " + eventId.value()));
    EventSlug newSlug = command.slug() == null ? null : EventSlug.of(command.slug());
    if (newSlug != null && eventRepository.existsBySlugAndIdNot(newSlug, eventId)) {
      throw new EventConflictException("Event slug already exists: " + newSlug.value());
    }
    EventStatus newStatus = parseStatus(command.status());
    event.update(newSlug, command.title(), command.description(), newStatus, clock.instant());
    Event saved = eventRepository.save(event);
    return new UpdateEventResult(
        saved.id().value(),
        saved.slug().value(),
        saved.title(),
        saved.description(),
        saved.status().name(),
        saved.version(),
        saved.updatedAt());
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
