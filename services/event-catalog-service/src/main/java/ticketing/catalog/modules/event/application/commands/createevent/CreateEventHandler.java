package ticketing.catalog.modules.event.application.commands.createevent;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import ticketing.catalog.modules.event.application.exceptions.EventConflictException;
import ticketing.catalog.modules.event.application.ports.outbound.EventIdGenerator;
import ticketing.catalog.modules.event.application.ports.outbound.EventOutboxPort;
import ticketing.catalog.modules.event.application.ports.outbound.EventRepository;
import ticketing.catalog.modules.event.domain.aggregates.Event;
import ticketing.catalog.modules.event.domain.valueobjects.EventSlug;
import ticketing.catalog.sharedkernel.transaction.TransactionRunner;

public final class CreateEventHandler {
  private final EventRepository eventRepository;
  private final EventOutboxPort outboxPort;
  private final EventIdGenerator idGenerator;
  private final TransactionRunner transactions;
  private final Clock clock;

  public CreateEventHandler(
      EventRepository eventRepository,
      EventIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this(eventRepository, null, idGenerator, transactions, clock);
  }

  public CreateEventHandler(
      EventRepository eventRepository,
      EventOutboxPort outboxPort,
      EventIdGenerator idGenerator,
      TransactionRunner transactions,
      Clock clock) {
    this.eventRepository = Objects.requireNonNull(eventRepository, "eventRepository required");
    this.outboxPort = outboxPort;
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public CreateEventResult handle(CreateEventCommand command) {
    Objects.requireNonNull(command, "command required");
    EventSlug slug = EventSlug.of(command.slug());
    return transactions.execute(
        () -> {
          if (eventRepository.existsBySlug(slug)) {
            throw new EventConflictException("Event slug already exists: " + slug.value());
          }
          Instant now = clock.instant();
          Event saved =
              eventRepository.save(
                  Event.createDraft(
                      idGenerator.nextEventId(),
                      slug,
                      command.title(),
                      command.description(),
                      now));
          if (outboxPort != null) {
            outboxPort.recordEventLifecycle(saved, "EventCreated", now);
          }
          return new CreateEventResult(
              saved.id().value(),
              saved.slug().value(),
              saved.title(),
              saved.description(),
              saved.status().name(),
              saved.version(),
              saved.createdAt());
        });
  }
}
