package ticketing.inventoryreservation.configuration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import java.util.function.Predicate;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.configurepolicy.ConfigurePolicyHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.executeescrowtransfer.ExecuteEscrowTransferResult;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingCommand;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingHandler;
import ticketing.inventoryreservation.modules.inventory.application.commands.managegrantbinding.ManageGrantBindingResult;
import ticketing.inventoryreservation.modules.inventory.application.ports.outbound.PeerLaneGatewayPort;
import ticketing.inventoryreservation.modules.inventory.domain.exceptions.InventoryDomainException;
import ticketing.inventoryreservation.modules.inventory.infrastructure.ownership.HttpPeerLaneGateway;

/**
 * Internal peer-to-peer lane owner RPC ingress filter handling {@code POST
 * /internal/lane-owner-rpc} with constant-time shared token auth and single-hop loop guard.
 */
public final class PeerLaneRpcFilter extends OncePerRequestFilter {
  private static final int MAX_BODY_BYTES = 262_144;

  private final String internalAuthToken;
  private final ObjectMapper objectMapper;
  private final ConfigurePolicyHandler configurePolicyHandler;
  private final ManageGrantBindingHandler manageGrantBindingHandler;
  private final ExecuteEscrowTransferHandler executeEscrowTransferHandler;
  private final Predicate<String> rawCommandDispatcher;

  public PeerLaneRpcFilter(
      String internalAuthToken,
      ObjectMapper objectMapper,
      ConfigurePolicyHandler configurePolicyHandler,
      ManageGrantBindingHandler manageGrantBindingHandler,
      ExecuteEscrowTransferHandler executeEscrowTransferHandler,
      Predicate<String> rawCommandDispatcher) {
    this.internalAuthToken = internalAuthToken == null ? "" : internalAuthToken.trim();
    this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper required").copy();
    this.configurePolicyHandler =
        Objects.requireNonNull(configurePolicyHandler, "configurePolicyHandler required");
    this.manageGrantBindingHandler =
        Objects.requireNonNull(manageGrantBindingHandler, "manageGrantBindingHandler required");
    this.executeEscrowTransferHandler =
        Objects.requireNonNull(
            executeEscrowTransferHandler, "executeEscrowTransferHandler required");
    this.rawCommandDispatcher = rawCommandDispatcher;
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    return !"POST".equalsIgnoreCase(request.getMethod())
        || !HttpPeerLaneGateway.RPC_PATH.equals(request.getRequestURI());
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    if (!internalAuthToken.isBlank()) {
      String provided = request.getHeader(HttpPeerLaneGateway.INTERNAL_TOKEN_HEADER);
      if (provided == null
          || !MessageDigest.isEqual(
              internalAuthToken.getBytes(StandardCharsets.UTF_8),
              provided.getBytes(StandardCharsets.UTF_8))) {
        writeJson(response, 401, "{\"error\":\"UNAUTHORIZED_PEER_RPC\"}");
        return;
      }
    }
    String hop = request.getHeader(HttpPeerLaneGateway.PEER_HOP_HEADER);
    if (!"1".equals(hop)) {
      writeJson(response, 400, "{\"error\":\"INVALID_PEER_HOP\"}");
      return;
    }
    byte[] body = readBounded(request);
    if (body == null) {
      writeJson(response, 413, "{\"error\":\"PAYLOAD_TOO_LARGE\"}");
      return;
    }
    try {
      JsonNode root = objectMapper.readTree(body);
      String action = root.path("action").asText("");
      switch (action) {
        case "CONFIGURE_SINGLE_LANE" -> {
          PeerLaneGatewayPort.SingleLanePolicyPayload p =
              objectMapper.treeToValue(
                  root.get("command"), PeerLaneGatewayPort.SingleLanePolicyPayload.class);
          ConfigurePolicyCommand cmd =
              new ConfigurePolicyCommand(
                  p.operationId(),
                  p.action(),
                  p.performanceId(),
                  p.campaignId(),
                  p.offerPolicy(),
                  p.dedicatedAllocationTotal(),
                  p.totalQuantityCap(),
                  p.targetLaneId());
          var res = configurePolicyHandler.execute(cmd);
          writeJson(response, 200, objectMapper.writeValueAsString(res));
        }
        case "MANAGE_GRANT_BINDING" -> {
          PeerLaneGatewayPort.GrantBindingPayload p =
              objectMapper.treeToValue(
                  root.get("command"), PeerLaneGatewayPort.GrantBindingPayload.class);
          ManageGrantBindingCommand cmd =
              new ManageGrantBindingCommand(
                  p.operationId(),
                  p.performanceId(),
                  p.laneId(),
                  p.revoke(),
                  p.bindingKey(),
                  p.customerId(),
                  p.campaignId(),
                  p.expiresAt());
          ManageGrantBindingResult res = manageGrantBindingHandler.execute(cmd);
          PeerLaneGatewayPort.GrantBindingOutcome out =
              new PeerLaneGatewayPort.GrantBindingOutcome(
                  res.operationId(), res.bindingKey(), res.outcome());
          writeJson(response, 200, objectMapper.writeValueAsString(out));
        }
        case "EXECUTE_ESCROW_TRANSFER" -> {
          PeerLaneGatewayPort.EscrowTransferPayload p =
              objectMapper.treeToValue(
                  root.get("command"), PeerLaneGatewayPort.EscrowTransferPayload.class);
          ExecuteEscrowTransferCommand cmd =
              new ExecuteEscrowTransferCommand(
                  p.transferId(),
                  p.performanceId(),
                  p.sourceLaneId(),
                  p.destinationLaneId(),
                  p.categoryId(),
                  p.offerId(),
                  p.sourceType(),
                  p.quantity(),
                  p.quotaQuantity());
          ExecuteEscrowTransferResult res = executeEscrowTransferHandler.execute(cmd);
          PeerLaneGatewayPort.EscrowTransferOutcome out =
              new PeerLaneGatewayPort.EscrowTransferOutcome(
                  res.transferId(),
                  res.status(),
                  res.sourceDebitEpoch(),
                  res.sourceDebitSeq(),
                  res.destCreditEpoch(),
                  res.destCreditSeq());
          writeJson(response, 200, objectMapper.writeValueAsString(out));
        }
        case "RAW_SQS_COMMAND" -> {
          if (rawCommandDispatcher == null) {
            writeJson(response, 503, "{\"error\":\"RAW_DISPATCHER_UNAVAILABLE\"}");
            return;
          }
          boolean ok = rawCommandDispatcher.test(root.path("rawCommandBody").asText(""));
          writeJson(response, ok ? 200 : 503, ok ? "{\"ok\":true}" : "{\"ok\":false}");
        }
        default -> writeJson(response, 400, "{\"error\":\"UNKNOWN_PEER_ACTION\"}");
      }
    } catch (InventoryDomainException ex) {
      writeJson(response, 503, "{\"code\":\"" + ex.code().name() + "\"}");
    } catch (RuntimeException ex) {
      writeJson(response, 500, "{\"error\":\"PEER_RPC_ERROR\"}");
    }
  }

  private static byte[] readBounded(HttpServletRequest request) throws IOException {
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

  private static void writeJson(HttpServletResponse response, int status, String json)
      throws IOException {
    response.setStatus(status);
    response.setContentType("application/json");
    response.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
  }
}
