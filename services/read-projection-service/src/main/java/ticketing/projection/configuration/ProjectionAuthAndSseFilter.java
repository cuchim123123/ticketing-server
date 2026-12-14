package ticketing.projection.configuration;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionAccessDeniedException;
import ticketing.projection.modules.readmodel.application.exceptions.ProjectionNotFoundException;
import ticketing.projection.modules.readmodel.application.models.BookingStreamEvent;
import ticketing.projection.modules.readmodel.application.ports.outbound.RealtimeBrokerPort;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotHandler;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotQuery;
import ticketing.projection.modules.readmodel.application.queries.getbookingstreamsnapshot.GetBookingStreamSnapshotResult;

/**
 * Enforces RS256 Bearer authentication on internal projection endpoints and serves continuous,
 * non-blocking Servlet AsyncContext SSE streams at GET /api/v1/bookings/{bookingId}/stream
 * (Authorization: Bearer ONLY — rejecting ?token= per SEC-004, duplicate Authorization headers with
 * 401, subscribe-before-snapshot handshake, monotonic Last-Event-ID replay without duplicates,
 * periodic heartbeats, bounded concurrent connections and per-session queues, and clean disconnect
 * cleanup).
 */
public final class ProjectionAuthAndSseFilter extends OncePerRequestFilter {
  private static final Logger LOGGER = LoggerFactory.getLogger(ProjectionAuthAndSseFilter.class);
  private static final Pattern SSE_PATH =
      Pattern.compile("^/api/v1/bookings/([0-9a-fA-F\\-]{36})/stream$");

  private final RsaJwtVerifier jwtVerifier;
  private final GetBookingStreamSnapshotHandler streamSnapshotHandler;
  private final RealtimeBrokerPort realtimeBroker;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final int maxConnections;
  private final long heartbeatIntervalMs;
  private final long sessionTimeoutMs;
  private final int queueCapacity;
  private final AtomicInteger activeConnectionCount = new AtomicInteger(0);
  private final Map<UUID, SseSession> activeSessions = new ConcurrentHashMap<>();
  private final ScheduledExecutorService heartbeatExecutor =
      Executors.newSingleThreadScheduledExecutor();

  public ProjectionAuthAndSseFilter(
      RsaJwtVerifier jwtVerifier,
      GetBookingStreamSnapshotHandler streamSnapshotHandler,
      RealtimeBrokerPort realtimeBroker,
      ObjectMapper objectMapper,
      Clock clock,
      int maxConnections,
      long heartbeatIntervalMs,
      long sessionTimeoutMs,
      int queueCapacity) {
    this.jwtVerifier = Objects.requireNonNull(jwtVerifier, "jwtVerifier required");
    this.streamSnapshotHandler =
        Objects.requireNonNull(streamSnapshotHandler, "streamSnapshotHandler required");
    this.realtimeBroker = Objects.requireNonNull(realtimeBroker, "realtimeBroker required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.maxConnections = Math.max(1, maxConnections);
    this.heartbeatIntervalMs = Math.max(200L, heartbeatIntervalMs);
    this.sessionTimeoutMs = Math.max(1_000L, sessionTimeoutMs);
    this.queueCapacity = Math.max(8, queueCapacity);
    this.heartbeatExecutor.scheduleWithFixedDelay(
        this::sendHeartbeatsAndExpire,
        this.heartbeatIntervalMs,
        this.heartbeatIntervalMs,
        TimeUnit.MILLISECONDS);
  }

  public int activeConnectionCount() {
    return activeConnectionCount.get();
  }

  @PreDestroy
  public void shutdown() {
    for (SseSession session : activeSessions.values()) {
      session.close();
    }
    heartbeatExecutor.shutdownNow();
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
      writeProblem(
          response,
          HttpServletResponse.SC_BAD_REQUEST,
          "Bad Request",
          "Tokens must be sent in Authorization Bearer header, never in query string");
      return;
    }

    List<String> authHeaders = Collections.list(request.getHeaders("Authorization"));
    if (authHeaders.size() > 1) {
      writeProblem(
          response,
          HttpServletResponse.SC_UNAUTHORIZED,
          "Unauthorized",
          "Multiple Authorization headers are forbidden");
      return;
    }

    Optional<RsaJwtVerifier.VerifiedPrincipal> claimsOpt = authenticate(authHeaders);
    if (claimsOpt.isEmpty()) {
      writeProblem(
          response,
          HttpServletResponse.SC_UNAUTHORIZED,
          "Unauthorized",
          "Valid RS256 Bearer token required");
      return;
    }
    RsaJwtVerifier.VerifiedPrincipal claims = claimsOpt.get();

    if (path.startsWith("/api/v1/internal/")) {
      boolean internalAllowed =
          claims.roles().contains("INTERNAL_SERVICE") || claims.roles().contains("ORGANIZER_ADMIN");
      if (!internalAllowed) {
        writeProblem(
            response, HttpServletResponse.SC_FORBIDDEN, "Forbidden", "Internal role required");
        return;
      }
      filterChain.doFilter(request, response);
      return;
    }

    Matcher sseMatch = SSE_PATH.matcher(path);
    if ("GET".equalsIgnoreCase(request.getMethod()) && sseMatch.matches()) {
      serveContinuousBookingSse(UUID.fromString(sseMatch.group(1)), claims, request, response);
      return;
    }

    filterChain.doFilter(request, response);
  }

  private void serveContinuousBookingSse(
      UUID bookingId,
      RsaJwtVerifier.VerifiedPrincipal claims,
      HttpServletRequest request,
      HttpServletResponse response)
      throws IOException {
    if (activeConnectionCount.incrementAndGet() > maxConnections) {
      activeConnectionCount.decrementAndGet();
      writeProblem(
          response,
          HttpServletResponse.SC_SERVICE_UNAVAILABLE,
          "Service Unavailable",
          "Maximum concurrent SSE connections reached");
      return;
    }

    long afterSeq = parseLastEventId(request.getHeader("Last-Event-ID"));
    boolean admin = claims.roles().contains("ORGANIZER_ADMIN");
    UUID requesterId = claims.userId();
    UUID sessionId = nextUuidV7();
    Instant expiresAt = clock.instant().plusMillis(sessionTimeoutMs);
    SseSession session = new SseSession(sessionId, response, expiresAt, queueCapacity);

    // Subscribe-before-snapshot handshake guarantees zero lost events between read & live stream!
    AutoCloseable subscription = realtimeBroker.subscribe(bookingId, session::onLiveEvent);
    session.attachSubscription(subscription);
    try {
      GetBookingStreamSnapshotResult result =
          streamSnapshotHandler.handle(
              new GetBookingStreamSnapshotQuery(bookingId, requesterId, admin, afterSeq));

      AsyncContext async = request.startAsync(request, response);
      async.setTimeout(sessionTimeoutMs);
      session.attachAsync(async);
      activeSessions.put(sessionId, session);

      async.addListener(
          new AsyncListener() {
            @Override
            public void onComplete(AsyncEvent event) {
              session.close();
            }

            @Override
            public void onTimeout(AsyncEvent event) {
              session.close();
            }

            @Override
            public void onError(AsyncEvent event) {
              session.close();
            }

            @Override
            public void onStartAsync(AsyncEvent event) {
              // No-op
            }
          });

      session.writeInitialHandshakeAndEnableLive(result, afterSeq);
    } catch (ProjectionAccessDeniedException ex) {
      session.close();
      writeProblem(response, HttpServletResponse.SC_FORBIDDEN, "Forbidden", ex.getMessage());
    } catch (ProjectionNotFoundException ex) {
      session.close();
      writeProblem(response, HttpServletResponse.SC_NOT_FOUND, "Not Found", ex.getMessage());
    } catch (IOException | RuntimeException ex) {
      session.close();
      throw ex;
    }
  }

  private void sendHeartbeatsAndExpire() {
    try {
      Instant now = clock.instant();
      for (SseSession session : activeSessions.values()) {
        if (!now.isBefore(session.expiresAt())) {
          session.close();
        } else {
          session.sendHeartbeat();
        }
      }
    } catch (Throwable ex) {
      LOGGER.warn("SSE heartbeat sweep error: {}", ex.getMessage());
    }
  }

  private Optional<RsaJwtVerifier.VerifiedPrincipal> authenticate(List<String> authHeaders) {
    if (authHeaders.isEmpty()) {
      return Optional.empty();
    }
    String auth = authHeaders.getFirst();
    if (auth == null || !auth.startsWith("Bearer ")) {
      return Optional.empty();
    }
    return jwtVerifier.verify(auth.substring("Bearer ".length()).trim(), clock.instant());
  }

  private static void writeProblem(
      HttpServletResponse response, int status, String title, String detail) throws IOException {
    if (response.isCommitted()) {
      return;
    }
    String safeDetail = detail == null ? "" : detail.replace("\\", "\\\\").replace("\"", "\\\"");
    response.setStatus(status);
    response.setContentType("application/problem+json");
    response.setCharacterEncoding(StandardCharsets.UTF_8.name());
    response
        .getWriter()
        .write(
            "{\"title\":\""
                + title
                + "\",\"status\":"
                + status
                + ",\"detail\":\""
                + safeDetail
                + "\"}");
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

  private final class SseSession {
    private final UUID id;
    private final HttpServletResponse response;
    private final Instant expiresAt;
    private final ArrayBlockingQueue<BookingStreamEvent> pendingQueue;
    private final ReentrantLock writeLock = new ReentrantLock();
    private final AtomicBoolean liveMode = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong lastSentSeq = new AtomicLong(0L);
    private volatile AutoCloseable subscription;
    private volatile AsyncContext asyncContext;

    SseSession(UUID id, HttpServletResponse response, Instant expiresAt, int capacity) {
      this.id = id;
      this.response = Objects.requireNonNull(response, "response required");
      this.expiresAt = expiresAt;
      this.pendingQueue = new ArrayBlockingQueue<>(capacity);
    }

    Instant expiresAt() {
      return expiresAt;
    }

    void attachSubscription(AutoCloseable sub) {
      this.subscription = sub;
    }

    void attachAsync(AsyncContext async) {
      this.asyncContext = async;
    }

    void writeInitialHandshakeAndEnableLive(
        GetBookingStreamSnapshotResult result, long requestedAfterSeq) throws IOException {
      writeLock.lock();
      try {
        if (closed.get()) {
          return;
        }
        HttpServletResponse resp = this.response;
        resp.setStatus(HttpServletResponse.SC_OK);
        resp.setContentType("text/event-stream;charset=UTF-8");
        resp.setHeader("Cache-Control", "no-store, no-cache, must-revalidate");
        resp.setHeader("X-Accel-Buffering", "no");

        PrintWriter out = resp.getWriter();
        long snapshotSeq = result.snapshot().latestSequence();
        out.write("id: " + snapshotSeq + "\n");
        out.write("event: snapshot\n");
        out.write("data: " + objectMapper.writeValueAsString(result.snapshot()) + "\n\n");

        // On initial connect (no Last-Event-ID), start live watermark at snapshotSeq so earlier
        // historical events 1..snapshotSeq are never replayed backwards; on reconnect with
        // Last-Event-ID: N, replay strictly > N monotonically (AUD-26).
        long watermark = requestedAfterSeq > 0L ? requestedAfterSeq : snapshotSeq;
        for (BookingStreamEvent missed : result.missedEvents()) {
          if (missed.sequence() > watermark) {
            writeEvent(out, missed);
            watermark = missed.sequence();
          }
        }
        lastSentSeq.set(Math.max(watermark, snapshotSeq));
        drainQueueLocked(out);
        out.write(": connected\n\n");
        out.flush();
        if (out.checkError()) {
          close();
          return;
        }
        liveMode.set(true);
        drainQueueLocked(out);
        out.flush();
      } finally {
        writeLock.unlock();
      }
    }

    void onLiveEvent(BookingStreamEvent event) {
      if (closed.get() || event == null) {
        return;
      }
      if (!pendingQueue.offer(event)) {
        LOGGER.warn("Closing slow SSE consumer session={} (queue overflow)", id);
        close();
        return;
      }
      if (!liveMode.get()) {
        return;
      }
      writeLock.lock();
      try {
        if (closed.get()) {
          return;
        }
        PrintWriter out = response.getWriter();
        drainQueueLocked(out);
        out.flush();
        if (out.checkError()) {
          close();
        }
      } catch (IOException | IllegalStateException ex) {
        close();
      } finally {
        writeLock.unlock();
      }
    }

    void sendHeartbeat() {
      if (closed.get() || !liveMode.get()) {
        return;
      }
      writeLock.lock();
      try {
        if (closed.get()) {
          return;
        }
        PrintWriter out = response.getWriter();
        out.write(": heartbeat\n\n");
        out.flush();
        if (out.checkError()) {
          close();
        }
      } catch (IOException | IllegalStateException ex) {
        close();
      } finally {
        writeLock.unlock();
      }
    }

    private void drainQueueLocked(PrintWriter out) {
      BookingStreamEvent next;
      while ((next = pendingQueue.poll()) != null) {
        long current = lastSentSeq.get();
        if (next.sequence() > current) {
          writeEvent(out, next);
          lastSentSeq.set(next.sequence());
        }
      }
    }

    private void writeEvent(PrintWriter out, BookingStreamEvent evt) {
      out.write("id: " + evt.sequence() + "\n");
      out.write("event: " + evt.eventType() + "\n");
      out.write("data: " + evt.payloadJson() + "\n\n");
    }

    void close() {
      if (!closed.compareAndSet(false, true)) {
        return;
      }
      activeSessions.remove(id);
      activeConnectionCount.decrementAndGet();
      AutoCloseable sub = this.subscription;
      if (sub != null) {
        try {
          sub.close();
        } catch (Exception ex) {
          LOGGER.debug("Error closing SSE subscription session={}: {}", id, ex.getMessage());
        }
      }
      AsyncContext async = this.asyncContext;
      if (async != null) {
        try {
          async.complete();
        } catch (IllegalStateException ex) {
          LOGGER.debug("SSE async context already completed session={}: {}", id, ex.getMessage());
        }
      }
    }
  }

  private static final SecureRandom UUID_RANDOM = new SecureRandom();
  private static final Object UUID_LOCK = new Object();
  private static long lastUuidTimestampMs = -1L;
  private static int uuidSequence = 0;

  private static UUID nextUuidV7() {
    long ts;
    int seq;
    synchronized (UUID_LOCK) {
      ts = System.currentTimeMillis();
      if (ts > lastUuidTimestampMs) {
        lastUuidTimestampMs = ts;
        uuidSequence = UUID_RANDOM.nextInt(1024);
      } else {
        uuidSequence++;
        if (uuidSequence > 0xFFF) {
          lastUuidTimestampMs++;
          uuidSequence = 0;
        }
        ts = lastUuidTimestampMs;
      }
      seq = uuidSequence;
    }
    long msb = ((ts & 0xFFFF_FFFF_FFFFL) << 16) | 0x7000L | (seq & 0x0FFFL);
    long lsb = (UUID_RANDOM.nextLong() & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;
    return new UUID(msb, lsb);
  }
}
