package ticketing.projection.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionAccessDeniedException;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionNotFoundException;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotHandler;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotQuery;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotResult;

/**
 * Enforces RS256 Bearer authentication on internal projection endpoints and serves authenticated
 * private SSE streams at GET /api/v1/bookings/{bookingId}/stream (Authorization: Bearer ONLY —
 * strictly rejecting ?token=... query params per SEC-004, subscribe-before-snapshot handshake,
 * Last-Event-ID cursor replay, and Cache-Control: no-store).
 */
public final class ProjectionAuthAndSseFilter extends OncePerRequestFilter {
  private static final Pattern SSE_PATH =
      Pattern.compile("^/api/v1/bookings/([0-9a-fA-F\\-]{36})/stream$");

  private final RsaJwtVerifier jwtVerifier;
  private final GetBookingStreamSnapshotHandler streamSnapshotHandler;
  private final RealtimeBrokerPort realtimeBroker;
  private final ObjectMapper objectMapper;
  private final Clock clock;

  public ProjectionAuthAndSseFilter(
      RsaJwtVerifier jwtVerifier,
      GetBookingStreamSnapshotHandler streamSnapshotHandler,
      RealtimeBrokerPort realtimeBroker,
      ObjectMapper objectMapper,
      Clock clock) {
    this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier required");
    this.streamSnapshotHandler =
        Objects.requireNonNull(streamSnapshotHandler, "streamSnapshotHandler required");
    this.realtimeBroker = Objects.requireNonNull(realtimeBroker, "realtimeBroker required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    String path = request.getRequestURI();
    if (path.startsWith("/actuator/") || path.startsWith("/api/v1/public/")) {
      filterChain.doFilter(request, response);
      return;
    }

    // SEC-004: Reject bearer tokens passed in URL query string!
    if (request.getParameter("token") != null || request.getParameter("access_token") != null) {
      response.sendError(
          HttpServletResponse.SC_BAD_REQUEST,
          "Tokens must be sent in Authorization Bearer header, never in query string");
      return;
    }

    Optional<RsaJwtVerifier.VerifiedPrincipal> claimsOpt = authenticate(request);
    if (claimsOpt.isEmpty()) {
      response.sendError(HttpServletResponse.SC_UNAUTHORIZED, "Valid RS256 Bearer token required");
      return;
    }
    RsaJwtVerifier.VerifiedPrincipal claims = claimsOpt.get();

    if (path.startsWith("/api/v1/internal/")) {
      boolean internalAllowed =
          claims.roles().contains("INTERNAL_SERVICE") || claims.roles().contains("ORGANIZER_ADMIN");
      if (!internalAllowed) {
        response.sendError(HttpServletResponse.SC_FORBIDDEN, "Internal role required");
        return;
      }
      filterChain.doFilter(request, response);
      return;
    }

    Matcher sseMatch = SSE_PATH.matcher(path);
    if ("GET".equalsIgnoreCase(request.getMethod()) && sseMatch.matches()) {
      servePrivateBookingSse(UUID.fromString(sseMatch.group(1)), claims, request, response);
      return;
    }

    filterChain.doFilter(request, response);
  }

  private void servePrivateBookingSse(
      UUID bookingId,
      RsaJwtVerifier.VerifiedPrincipal claims,
      HttpServletRequest request,
      HttpServletResponse response)
      throws IOException {
    long afterSeq = parseLastEventId(request.getHeader("Last-Event-ID"));
    boolean admin = claims.roles().contains("ORGANIZER_ADMIN");
    UUID requesterId = claims.userId();

    // Subscribe-before-snapshot handshake guarantees zero lost events between read & stream!
    List<BookingStreamEvent> buffered = new java.util.concurrent.CopyOnWriteArrayList<>();
    AutoCloseable subscription = realtimeBroker.subscribe(bookingId, buffered::add);
    try {
      GetBookingStreamSnapshotResult result =
          streamSnapshotHandler.handle(
              new GetBookingStreamSnapshotQuery(bookingId, requesterId, admin, afterSeq));

      response.setStatus(HttpServletResponse.SC_OK);
      response.setContentType("text/event-stream;charset=UTF-8");
      response.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
      response.setHeader("X-Accel-Buffering", "no");

      PrintWriter out = response.getWriter();
      long latestSeq = result.snapshot().latestSequence();
      out.write("id: " + latestSeq + "\n");
      out.write("event: snapshot\n");
      out.write("data: " + objectMapper.writeValueAsString(result.snapshot()) + "\n\n");

      for (BookingStreamEvent missed : result.missedEvents()) {
        out.write("id: " + missed.sequence() + "\n");
        out.write("event: " + missed.eventType() + "\n");
        out.write("data: " + missed.payloadJson() + "\n\n");
      }
      for (BookingStreamEvent live : buffered) {
        if (live.sequence() > latestSeq) {
          out.write("id: " + live.sequence() + "\n");
          out.write("event: " + live.eventType() + "\n");
          out.write("data: " + live.payloadJson() + "\n\n");
        }
      }
      out.write(": heartbeat\n\n");
      out.flush();
    } catch (ProjectionAccessDeniedException ex) {
      response.sendError(HttpServletResponse.SC_FORBIDDEN, ex.getMessage());
    } catch (ProjectionNotFoundException ex) {
      response.sendError(HttpServletResponse.SC_NOT_FOUND, ex.getMessage());
    } finally {
      try {
        subscription.close();
      } catch (Exception ignored) {
        response.setHeader("X-Stream-Closed", "true");
      }
    }
  }

  private Optional<RsaJwtVerifier.VerifiedPrincipal> authenticate(HttpServletRequest request) {
    String auth = request.getHeader("Authorization");
    if (auth == null || !auth.startsWith("Bearer ")) {
      return Optional.empty();
    }
    return jwtVerifier.verify(auth.substring("Bearer ".length()).trim(), clock.instant());
  }

  private static long parseLastEventId(String raw) {
    if (raw == null || raw.isBlank()) {
      return 0L;
    }
    try {
      return Math.max(0L, Long.parseLong(raw.trim()));
    } catch (NumberFormatException ex) {
      return 0L;
    }
  }
}
