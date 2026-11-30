package ticketing.admission.architecture;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static ticketing.admission.architecture.ArchitectureFixture.feature;
import static ticketing.admission.architecture.RuleFixtureTest.expect;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class TransportFixtureTest {
  private static final String HTTP = "booking.presentation.http.getbooking";
  @TempDir Path scratch;

  @Test
  void acceptsSeparateHttpPayloadsAndDispatchToApplication() throws Exception {
    var issues =
        FixtureRunner.inspect(
            scratch,
            withAnnotations(
                feature(HTTP, "GetBookingRequest", "public record GetBookingRequest() {}"),
                feature(HTTP, "GetBookingResponse", "public record GetBookingResponse() {}"),
                feature(
                    "booking.application.queries.getbooking",
                    "GetBookingQuery",
                    "public record GetBookingQuery() {}"),
                feature(
                    "booking.application.queries.getbooking",
                    "GetBookingHandler",
                    """
                    public final class GetBookingHandler {
                      public void handle(GetBookingQuery query) {}
                    }
                    """),
                feature(
                    HTTP,
                    "GetBookingController",
                    """
                    import fixture.service.modules.booking.application.queries.getbooking.GetBookingHandler;
                    import fixture.service.modules.booking.application.queries.getbooking.GetBookingQuery;
                    import org.springframework.web.bind.annotation.GetMapping;
                    import org.springframework.web.bind.annotation.RequestBody;
                    public final class GetBookingController {
                      private final GetBookingHandler handler;
                      public GetBookingController(GetBookingHandler handler) { this.handler = handler; }
                      @GetMapping public GetBookingResponse dispatch(@RequestBody GetBookingRequest body) {
                        handler.handle(new GetBookingQuery());
                        return new GetBookingResponse();
                      }
                    }
                    """)));
    assertTrue(issues.isEmpty(), issues::toString);
  }

  @Test
  void acceptsMatchingInboundInterfaceWithWrappedPayloads() throws Exception {
    var path = "booking.presentation.http.listbookings";
    var issues =
        FixtureRunner.inspect(
            scratch,
            withAnnotations(
                feature(path, "ListBookingsRequest", "public record ListBookingsRequest() {}"),
                feature(path, "ListBookingsResponse", "public record ListBookingsResponse() {}"),
                feature(
                    "booking.application.ports.inbound.listbookings",
                    "ListBookingsUseCase",
                    "public interface ListBookingsUseCase { void list(); }"),
                feature(
                    path,
                    "ListBookingsController",
                    """
                    import fixture.service.modules.booking.application.ports.inbound.listbookings.ListBookingsUseCase;
                    import java.util.List;
                    import org.springframework.web.bind.annotation.GetMapping;
                    import org.springframework.web.bind.annotation.RequestBody;
                    public final class ListBookingsController {
                      @GetMapping public List<ListBookingsResponse> dispatch(
                          @RequestBody List<ListBookingsRequest> body, ListBookingsUseCase useCase) {
                        useCase.list();
                        return List.of();
                      }
                    }
                    """)));
    assertTrue(issues.isEmpty(), issues::toString);
  }

  @Test
  void rejectsOutboundAccessSecondHandlerAndMixedBody() throws Exception {
    var issues =
        FixtureRunner.inspect(
            scratch,
            withAnnotations(
                feature(HTTP, "GetBookingRequest", "public record GetBookingRequest() {}"),
                feature(HTTP, "GetBookingResponse", "public record GetBookingResponse() {}"),
                feature(
                    "booking.application.queries.getbooking",
                    "GetBookingHandler",
                    "public final class GetBookingHandler { public void run() {} }"),
                feature(
                    "booking.application.queries.listbookings",
                    "ListBookingsHandler",
                    "public final class ListBookingsHandler { public void run() {} }"),
                feature(
                    "booking.application.ports.outbound",
                    "StorePort",
                    "public interface StorePort { void write(); }"),
                feature(
                    HTTP,
                    "GetBookingController",
                    """
                    import fixture.service.modules.booking.application.ports.outbound.StorePort;
                    import fixture.service.modules.booking.application.queries.getbooking.GetBookingHandler;
                    import fixture.service.modules.booking.application.queries.listbookings.ListBookingsHandler;
                    import java.util.Map;
                    import org.springframework.web.bind.annotation.GetMapping;
                    import org.springframework.web.bind.annotation.RequestBody;
                    public final class GetBookingController {
                      @GetMapping public GetBookingResponse dispatch(
                          @RequestBody Map<GetBookingResponse, GetBookingRequest> body,
                          StorePort store, GetBookingHandler handler, ListBookingsHandler second) {
                        handler.run();
                        second.run();
                        store.write();
                        return new GetBookingResponse();
                      }
                    }
                    """)));
    assertTrue(
        issues.contains(
            "A4 source GetBookingController.java ->"
                + " fixture.service.modules.booking.application.ports.outbound.StorePort"),
        issues::toString);
    assertTrue(
        issues.contains(
            "A4 multiple use-case dispatch targets:"
                + " fixture.service.modules.booking.presentation.http.getbooking.GetBookingController"),
        issues::toString);
    assertTrue(
        issues.stream()
            .anyMatch(
                issue ->
                    issue.startsWith(
                        "A5 HTTP request body:"
                            + " fixture.service.modules.booking.presentation.http.getbooking.GetBookingController.dispatch(")),
        issues::toString);
  }

  @Test
  void rejectsMixedControllerRolesDirectionAndPersistencePayloads() throws Exception {
    var issues =
        FixtureRunner.inspect(
            scratch,
            withAnnotations(
                feature(HTTP, "GetBookingRequestDto", "public record GetBookingRequestDto() {}"),
                feature(HTTP, "GetBookingResponseDto", "public record GetBookingResponseDto() {}"),
                feature(HTTP, "GetBookingResponse", "public record GetBookingResponse() {}"),
                feature(
                    "booking.infrastructure.persistence.jpa",
                    "BookingJpaEntity",
                    "public record BookingJpaEntity() {}"),
                feature(
                    HTTP,
                    "GetBookingController",
                    """
                    import fixture.service.modules.booking.infrastructure.persistence.jpa.BookingJpaEntity;
                    import org.springframework.web.bind.annotation.GetMapping;
                    import org.springframework.web.bind.annotation.RequestBody;
                    public final class GetBookingController {
                      @GetMapping public java.util.List<BookingJpaEntity> first(@RequestBody GetBookingResponse body) {
                        return java.util.List.of();
                      }
                      @GetMapping public GetBookingResponseDto second(@RequestBody GetBookingRequestDto body) {
                        return null;
                      }
                    }
                    """),
                feature(
                    "booking.application.models",
                    "WrongController",
                    """
                    public final class WrongController {}
                    """)));
    expect(issues, "A4 one entry point", "GetBookingController");
    expect(issues, "A4 controller placement", "WrongController");
    expect(issues, "A4", "BookingJpaEntity");
    expect(issues, "A5 HTTP response payload", "BookingJpaEntity");
    expect(issues, "A5 HTTP request body", "GetBookingResponse");
    expect(issues, "A5 HTTP DTO suffix", "GetBookingRequestDto");
    expect(issues, "A5 HTTP DTO suffix", "GetBookingResponseDto");
  }

  @Test
  void acceptsResponseEntityPayloadAndRejectsZeroDispatchController() throws Exception {
    var issues =
        FixtureRunner.inspect(
            scratch,
            withAnnotations(
                feature(HTTP, "GetBookingResponse", "public record GetBookingResponse() {}"),
                feature(
                    "booking.application.queries.getbooking",
                    "GetBookingQuery",
                    "public record GetBookingQuery() {}"),
                feature(
                    "booking.application.queries.getbooking",
                    "GetBookingHandler",
                    "public final class GetBookingHandler { public void handle(GetBookingQuery q)"
                        + " {} }"),
                feature(
                    HTTP,
                    "GetBookingController",
                    """
                    import fixture.service.modules.booking.application.queries.getbooking.GetBookingHandler;
                    import fixture.service.modules.booking.application.queries.getbooking.GetBookingQuery;
                    import java.net.URI;
                    import org.springframework.http.ResponseEntity;
                    import org.springframework.web.bind.annotation.GetMapping;
                    public final class GetBookingController {
                      private final GetBookingHandler handler;
                      public GetBookingController(GetBookingHandler handler) { this.handler = handler; }
                      @GetMapping public ResponseEntity<GetBookingResponse> dispatch() {
                        handler.handle(new GetBookingQuery());
                        return ResponseEntity.created(URI.create("/bookings/1")).body(new GetBookingResponse());
                      }
                    }
                    """),
                feature(
                    "booking.presentation.http.cancelbooking",
                    "CancelBookingResponse",
                    "public record CancelBookingResponse() {}"),
                feature(
                    "booking.presentation.http.cancelbooking",
                    "CancelBookingController",
                    """
                    import org.springframework.web.bind.annotation.GetMapping;
                    public final class CancelBookingController {
                      @GetMapping public CancelBookingResponse inlineOnly() {
                        return new CancelBookingResponse();
                      }
                    }
                    """)));
    expect(issues, "A4 controller must dispatch", "CancelBookingController");
    assertTrue(
        issues.stream().noneMatch(issue -> issue.contains("GetBookingController")),
        issues::toString);
  }

  private static ArchitectureFixture[] withAnnotations(ArchitectureFixture... fixtures) {
    return fixtures;
  }
}
