package ticketing.inventoryreservation.modules.inventory.infrastructure.ownership;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryErrorCode;

/**
 * HTTP/JSON peer-replica RPC client forwarding lane-owned commands to the active lane owner's
 * {@code /internal/lane-owner-rpc} endpoint with loop guard and bounded 2s timeout.
 */
public final class HttpPeerLaneGateway implements PeerLaneGatewayPort {
  public static final String RPC_PATH = "/internal/lane-owner-rpc";
  public static final String PEER_HOP_HEADER = "X-Inventory-Peer-Hop";
  public static final String INTERNAL_TOKEN_HEADER = "X-Internal-Service-Token";
  private static final Duration TIMEOUT = Duration.ofSeconds(2);

  private final ObjectMapper objectMapper;
  private final String internalAuthToken;
  private final HttpClient httpClient;

  public HttpPeerLaneGateway(ObjectMapper objectMapper, String internalAuthToken) {
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.httpClient = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
  }

  @Override
  public boolean forwardConfigureSingleLane(
      String ownerEndpoint, SingleLanePolicyPayload singleLanePayload) {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("action", "CONFIGURE_SINGLE_LANE");
    env.put("command", singleLanePayload);
    HttpResponse<byte[]> resp = sendRpc(ownerEndpoint, env);
    return resp.statusCode() >= 200 && resp.statusCode() < 300;
  }

  @Override
  public GrantBindingOutcome forwardManageGrantBinding(
      String ownerEndpoint, GrantBindingPayload payload) {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("action", "MANAGE_GRANT_BINDING");
    env.put("command", payload);
    HttpResponse<byte[]> resp = sendRpc(ownerEndpoint, env);
    if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer lane grant binding failed status=" + resp.statusCode());
    }
    try {
      return objectMapper.readValue(resp.body(), GrantBindingOutcome.class);
    } catch (IOException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Invalid peer ManageGrantBinding response: " + ex.getMessage());
    }
  }

  @Override
  public EscrowTransferOutcome forwardEscrowTransfer(
      String ownerEndpoint, EscrowTransferPayload payload) {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("action", "EXECUTE_ESCROW_TRANSFER");
    env.put("command", payload);
    HttpResponse<byte[]> resp = sendRpc(ownerEndpoint, env);
    if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer escrow transfer step failed status=" + resp.statusCode());
    }
    try {
      return objectMapper.readValue(resp.body(), EscrowTransferOutcome.class);
    } catch (IOException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Invalid peer ExecuteEscrowTransfer response: " + ex.getMessage());
    }
  }

  @Override
  public boolean forwardRawCommand(String ownerEndpoint, String rawCommandBody) {
    Map<String, Object> env = new LinkedHashMap<>();
    env.put("action", "RAW_SQS_COMMAND");
    env.put("rawCommandBody", rawCommandBody);
    HttpResponse<byte[]> resp = sendRpc(ownerEndpoint, env);
    return resp.statusCode() >= 200 && resp.statusCode() < 300;
  }

  private HttpResponse<byte[]> sendRpc(String ownerEndpoint, Map<String, Object> envelope) {
    if (ownerEndpoint == null || ownerEndpoint.isBlank()) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH, "Peer ownerEndpoint is blank");
    }
    String base =
        ownerEndpoint.endsWith("/")
            ? ownerEndpoint.substring(0, ownerEndpoint.length() - 1)
            : ownerEndpoint;
    try {
      byte[] body = objectMapper.writeValueAsBytes(envelope);
      HttpRequest.Builder req =
          HttpRequest.newBuilder(URI.create(base + RPC_PATH))
              .timeout(TIMEOUT)
              .header("Content-Type", "application/json")
              .header(PEER_HOP_HEADER, "1")
              .POST(HttpRequest.BodyPublishers.ofByteArray(body));
      if (!internalAuthToken.isBlank()) {
        req.header(INTERNAL_TOKEN_HEADER, internalAuthToken);
      }
      return httpClient.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
    } catch (IOException ex) {
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Peer RPC failed to " + ownerEndpoint + ": " + ex.getMessage());
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new InventoryDomainException(
          InventoryErrorCode.LANE_FENCED_OR_STALE_EPOCH,
          "Interrupted calling peer RPC at " + ownerEndpoint);
    }
  }

  static String decodeErrorBody(byte[] body) {
    return body == null ? "" : new String(body, StandardCharsets.UTF_8);
  }
}
