package ticketing.apigateway.configuration;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.web.filter.OncePerRequestFilter;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestCommand;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestHandler;
import ticketing.apigateway.modules.routing.application.commands.proxyrequest.ProxyRequestResult;

public final class EdgeProxyFilter extends OncePerRequestFilter {
  private final ProxyRequestHandler handler;

  public EdgeProxyFilter(ProxyRequestHandler handler) {
    this.handler = Objects.requireNonNull(handler, "handler required");
  }

  @Override
  protected boolean shouldNotFilter(HttpServletRequest request) {
    String path = request.getRequestURI();
    if ("OPTIONS".equalsIgnoreCase(request.getMethod())) {
      return true;
    }
    return path == null || (!path.equals("/.well-known/jwks.json") && !path.startsWith("/api/v1/"));
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws ServletException, IOException {
    Map<String, List<String>> headers = new LinkedHashMap<>();
    Enumeration<String> names = request.getHeaderNames();
    while (names != null && names.hasMoreElements()) {
      String name = names.nextElement();
      headers.put(name, Collections.list(request.getHeaders(name)));
    }
    byte[] rawBytes = request.getInputStream().readAllBytes();
    String body = new String(rawBytes, StandardCharsets.UTF_8);
    ProxyRequestResult result =
        handler.handle(
            new ProxyRequestCommand(
                request.getMethod(),
                request.getRequestURI(),
                request.getQueryString(),
                request.getRemoteAddr(),
                headers,
                body,
                rawBytes.length));
    response.setStatus(result.statusCode());
    for (Map.Entry<String, List<String>> entry : result.headers().entrySet()) {
      for (String value : entry.getValue()) {
        response.addHeader(entry.getKey(), value);
      }
    }
    byte[] outBytes = result.body().getBytes(StandardCharsets.UTF_8);
    if (outBytes.length > 0) {
      response.getOutputStream().write(outBytes);
      response.getOutputStream().flush();
    }
  }
}
