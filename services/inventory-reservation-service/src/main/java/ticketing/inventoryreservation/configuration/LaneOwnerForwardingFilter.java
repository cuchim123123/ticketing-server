package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryJournalStorePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.InventoryLaneEnginePort;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.LaneOwnershipPort;
import ticketing.inventoryreservation.modules.inventory.domain.policies.LaneRouter;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneKey;
import ticketing.inventoryreservation.modules.inventory.domain.valueobjects.LaneLease;

/**
 * Partition-aware lane-owner HTTP forwarding filter for multi-replica inventory deployments.
 *
 * <p>When a replica receives a mutating reservation/commit/release request for a lane actively
 * owned by a peer incarnation with a known {@code ownerEndpoint}, forwards the exact request once
 * (loop-guarded via {@code X-Inventory-Forward-Hop}) with a strict 2s deadline. Fails closed with
 * {@code 503} if forwarding fails or the lane has no reachable active owner.
 */
public final class LaneOwnerForwardingFilter extends OncePerRequestFilter {
  public static final String FORWARD_HOP_HEADER = "X-Inventory-Forward-Hop";
  private static final int MAX_BODY_BYTES = 262_144;
  private static final Duration FORWARD_TIMEOUT = Duration.ofSeconds(2);

  private final InventoryLaneEnginePort laneEngine;
  private final InventoryJournalStorePort journalStore;
  private final LaneOwnershipPort ownership;
  private final ObjectMapper objectMapper;
  private final Clock clock;
  private final HttpClient httpClient;

  public LaneOwnerForwardingFilter(
      InventoryLaneEnginePort laneEngine,
      InventoryJournalStorePort journalStore,
      LaneOwnershipPort ownership,
      ObjectMapper objectMapper,
      Clock clock) {
    this.laneEngine = Objects.requireNonNull(laneEngine, "laneEngine required");
    this.journalStore = Objects.requireNonNull(journalStore, "journalStore required");
    this.ownership = Objects.requireNonNull(ownership, "ownership required");
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.clock = Objects.requireNonNull(clock, "clock required");
    this.httpClient = HttpClient.newBuilder().connectTimeout(FORWARD_TIMEOUT).build();
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    if (!"POST".equalsIgnoreCase(request.getMethod())) {
      return true;
    }
    if (request.getHeader(FORWARD_HOP_HEADER) != null) {
      return true;
    }
    String path = request.getRequestURI();
    if (path == null) {
      return true;
    }
    return !("/api/v1/reservations".equals(path)
        || (path.startsWith("/api/v1/internal/inventory/reservations/")
            && (path.endsWith("/commit") || path.endsWith("/release"))));
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    byte[] body = readBoundedBody(request);
    if (body == null) {
      writeProblem(response, 413, "PAYLOAD_TOO_LARGE", "Request body exceeds 256 KiB limit");
      return;
    }

    Optional<LaneKey> targetLane = resolveTargetLane(request, body);
    if (targetLane.isPresent()) {
      Instant now = clock.instant();
      // Fast path: when this replica holds a fresh local active lease, dispatch locally without an
      // extra synchronous DynamoDB GetItem round-trip on the HTTP ingress path.
      if (!ownership.hasFreshLocalOwnership(targetLane.get(), now)) {
        Optional<LaneLease> leaseOpt = journalStore.findLeaseFresh(targetLane.get());
        if (leaseOpt.isPresent()) {
          LaneLease lease = leaseOpt.get();
          if (lease.isValidAt(now)
              && !ownership.ownerInstanceId().equals(lease.ownerInstanceId())
              && !lease.ownerEndpoint().isBlank()
              && !lease.ownerEndpoint().equals(ownership.ownerEndpoint())) {
            forwardToOwner(request, response, lease.ownerEndpoint(), body);
            return;
          }
        }
      }
    }

    filterChain.doFilter(new CachedBodyRequestWrapper(request, body), response);
  }

  private Optional<LaneKey> resolveTargetLane(HttpServletRequest request, byte[] body) {
    try {
      JsonNode json = objectMapper.readTree(body);
      String perfRaw = json.path("performanceId").asText("");
      if (perfRaw.isBlank()) {
        return Optional.empty();
      }
      UUID perfId = UUID.fromString(perfRaw);
      String path = request.getRequestURI();
      if ("/api/v1/reservations".equals(path)) {
        Principal principal = request.getUserPrincipal();
        if (principal == null || principal.getName() == null) {
          return Optional.empty();
        }
        int laneCount = laneEngine.configuredLaneCount(perfId);
        if (laneCount <= 0) {
          return Optional.empty();
        }
        return Optional.of(
            LaneRouter.assignLane(perfId, UUID.fromString(principal.getName()), laneCount));
      }
      if (json.hasNonNull("laneId")) {
        return Optional.of(new LaneKey(perfId, json.get("laneId").asInt()));
      }
      return Optional.empty();
    } catch (IOException | IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  private void forwardToOwner(
      HttpServletRequest request, HttpServletResponse response, String ownerBaseUrl, byte[] body)
      throws IOException {
    String normalizedBase =
        ownerBaseUrl.endsWith("/")
            ? ownerBaseUrl.substring(0, ownerBaseUrl.length() - 1)
            : ownerBaseUrl;
    String query = request.getQueryString();
    URI targetUri =
        URI.create(normalizedBase + request.getRequestURI() + (query != null ? "?" + query : ""));

    HttpRequest.Builder reqBuilder =
        HttpRequest.newBuilder(targetUri)
            .timeout(FORWARD_TIMEOUT)
            .header(FORWARD_HOP_HEADER, "1")
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(body));
    copyHeaderIfPresent(request, reqBuilder, "Authorization");
    copyHeaderIfPresent(request, reqBuilder, "Idempotency-Key");
    copyHeaderIfPresent(request, reqBuilder, "X-Authorization-Lease");

    try {
      HttpResponse<byte[]> upstream =
          httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofByteArray());
      response.setStatus(upstream.statusCode());
      upstream.headers().firstValue("Content-Type").ifPresent(response::setContentType);
      response.getOutputStream().write(upstream.body());
    } catch (IOException ex) {
      writeProblem(
          response,
          503,
          "LANE_FENCED_OR_STALE_EPOCH",
          "Failed forwarding request to lane owner " + ownerBaseUrl + ": " + ex.getMessage());
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      writeProblem(
          response,
          503,
          "LANE_FENCED_OR_STALE_EPOCH",
          "Interrupted forwarding request to lane owner " + ownerBaseUrl);
    }
  }

  private static void copyHeaderIfPresent(
      HttpServletRequest request, HttpRequest.Builder builder, String headerName) {
    String val = request.getHeader(headerName);
    if (val != null && !val.isBlank()) {
      builder.header(headerName, val);
    }
  }

  private static byte[] readBoundedBody(HttpServletRequest request) throws IOException {
    byte[] buf = new byte[MAX_BODY_BYTES + 1];
    int total = 0;
    try (var in = request.getInputStream()) {
      int n;
      while ((n = in.read(buf, total, buf.length - total)) != -1) {
        total += n;
        if (total > MAX_BODY_BYTES) {
          return null;
        }
      }
    }
    byte[] exact = new byte[total];
    System.arraycopy(buf, 0, exact, 0, total);
    return exact;
  }

  private static void writeProblem(
      HttpServletResponse response, int status, String code, String detail) throws IOException {
    response.setStatus(status);
    response.setContentType("application/problem+json");
    String json =
        "{\"type\":\"about:blank\",\"title\":\""
            + code
            + "\",\"status\":"
            + status
            + ",\"detail\":\""
            + detail.replace("\"", "'")
            + "\",\"code\":\""
            + code
            + "\"}";
    response.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
  }

  private static final class CachedBodyRequestWrapper extends HttpServletRequestWrapper {
    private final byte[] cachedBody;

    private CachedBodyRequestWrapper(HttpServletRequest request, byte[] cachedBody) {
      super(request);
      this.cachedBody = cachedBody;
    }

    @Override
    public ServletInputStream getInputStream() {
      ByteArrayInputStream bais = new ByteArrayInputStream(cachedBody);
      return new ServletInputStream() {
        @Override
        public boolean isFinished() {
          return bais.available() == 0;
        }

        @Override
        public boolean isReady() {
          return true;
        }

        @Override
        public void setReadListener(ReadListener readListener) {
          // Synchronous cached buffer
        }

        @Override
        public int read() {
          return bais.read();
        }
      };
    }
  }
}
