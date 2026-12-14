package ticketing.paymentegress.modules.egress.infrastructure.http;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import ticketing.paymentegress.modules.egress.application.models.OutboundProviderResponse;
import ticketing.paymentegress.modules.egress.application.ports.outbound.OutboundHttpsClient;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;
import ticketing.paymentegress.modules.egress.domain.valueobjects.ValidatedEndpoint;

/**
 * SSRF-hardened outbound provider HTTP/HTTPS client with full IPv4/IPv6 CIDR blocking (including
 * CGNAT, ULA, NAT64, IPv4-mapped IPv6), DNS-pinned socket connection (prevents DNS rebinding TOCTOU
 * while preserving TLS SNI & hostname verification), redirect prohibition, and bounded response
 * streaming.
 */
public final class JdkOutboundHttpsClient implements OutboundHttpsClient {
  private final boolean allowInsecureLocalForTests;
  private final int maxResponseBytes;

  public JdkOutboundHttpsClient(boolean allowInsecureLocalForTests) {
    this(allowInsecureLocalForTests, 1_048_576);
  }

  public JdkOutboundHttpsClient(boolean allowInsecureLocalForTests, int maxResponseBytes) {
    this.allowInsecureLocalForTests = allowInsecureLocalForTests;
    this.maxResponseBytes = Math.max(1024, maxResponseBytes);
  }

  @Override
  public OutboundProviderResponse execute(
      String method,
      ValidatedEndpoint target,
      Map<String, String> headers,
      String body,
      Duration timeout) {
    InetAddress pinnedAddress = resolveAndValidatePinnedIp(target.host());
    int timeoutMs = (int) Math.min(Integer.MAX_VALUE, Math.max(100L, timeout.toMillis()));
    HttpURLConnection conn = null;
    try {
      if ("https".equals(target.scheme())) {
        URI uri = URI.create(target.fullUrl());
        HttpsURLConnection https = (HttpsURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
        https.setSSLSocketFactory(
            new PinnedSslSocketFactory(
                (SSLSocketFactory) SSLSocketFactory.getDefault(),
                pinnedAddress,
                target.host(),
                Math.min(3000, timeoutMs)));
        conn = https;
      } else {
        // Local test HTTP: connect directly to pinned validated address (127.0.0.1).
        URI pinnedUri =
            URI.create(
                "http://" + pinnedAddress.getHostAddress() + ":" + target.port() + target.path());
        conn = (HttpURLConnection) pinnedUri.toURL().openConnection(Proxy.NO_PROXY);
      }

      conn.setInstanceFollowRedirects(false);
      conn.setConnectTimeout(Math.min(3000, timeoutMs));
      conn.setReadTimeout(timeoutMs);
      conn.setRequestMethod(method.trim().toUpperCase(Locale.ROOT));

      for (Map.Entry<String, String> entry : headers.entrySet()) {
        String lower = entry.getKey().toLowerCase(Locale.ROOT);
        if (!"host".equals(lower) && !"content-length".equals(lower)) {
          conn.setRequestProperty(entry.getKey(), entry.getValue());
        }
      }

      if (body != null && !body.isEmpty()) {
        byte[] payload = body.getBytes(StandardCharsets.UTF_8);
        conn.setDoOutput(true);
        conn.setFixedLengthStreamingMode(payload.length);
        try (OutputStream out = conn.getOutputStream()) {
          out.write(payload);
        }
      }

      int status = conn.getResponseCode();
      if (status >= 300 && status < 400) {
        throw new EgressPolicyViolationException("Outbound redirects are forbidden");
      }
      InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String responseBody;
      try {
        responseBody = readBoundedUtf8(stream, maxResponseBytes);
      } catch (ResponseTooLargeException ex) {
        return new OutboundProviderResponse(
            502, Map.of(), "{\"error\":\"EGRESS_RESPONSE_TOO_LARGE\"}");
      }

      Map<String, String> respHeaders = new LinkedHashMap<>();
      for (Map.Entry<String, List<String>> entry : conn.getHeaderFields().entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isEmpty()) {
          respHeaders.put(entry.getKey(), entry.getValue().getFirst());
        }
      }
      return new OutboundProviderResponse(status, respHeaders, responseBody);
    } catch (IOException ex) {
      return new OutboundProviderResponse(502, Map.of(), "{\"error\":\"EGRESS_TRANSPORT_FAILED\"}");
    } finally {
      if (conn != null) {
        conn.disconnect();
      }
    }
  }

  public InetAddress resolveAndValidatePinnedIp(String host) {
    try {
      InetAddress[] addresses = InetAddress.getAllByName(host);
      if (addresses.length == 0) {
        throw new EgressPolicyViolationException("No DNS addresses resolved for host: " + host);
      }
      for (InetAddress addr : addresses) {
        validateAddress(addr);
      }
      return addresses[0];
    } catch (IOException ex) {
      throw new EgressPolicyViolationException("Unable to resolve egress host: " + host);
    }
  }

  public void validateAddress(InetAddress addr) {
    if (addr.isLinkLocalAddress() || addr.isAnyLocalAddress() || addr.isMulticastAddress()) {
      throw new EgressPolicyViolationException("Resolved IP forbidden by SSRF guard");
    }
    if (!allowInsecureLocalForTests && (addr.isLoopbackAddress() || addr.isSiteLocalAddress())) {
      throw new EgressPolicyViolationException("Private/loopback resolved IP forbidden");
    }
    if (addr instanceof Inet4Address) {
      validateIpv4Bytes(addr.getAddress());
      return;
    }
    if (addr instanceof Inet6Address) {
      byte[] bytes = addr.getAddress();
      int b0 = bytes[0] & 0xFF;
      int b1 = bytes[1] & 0xFF;
      // IPv6 ULA fc00::/7
      if ((b0 & 0xFE) == 0xFC) {
        throw new EgressPolicyViolationException("IPv6 ULA private address forbidden");
      }
      // IPv6 Link-local fe80::/10
      if (b0 == 0xFE && (b1 & 0xC0) == 0x80) {
        throw new EgressPolicyViolationException("IPv6 link-local address forbidden");
      }
      // NAT64 well-known prefix 64:ff9b::/96 -> extract embedded IPv4
      if (b0 == 0x00
          && b1 == 0x64
          && (bytes[2] & 0xFF) == 0xFF
          && (bytes[3] & 0xFF) == 0x9B
          && bytes[4] == 0
          && bytes[5] == 0
          && bytes[6] == 0
          && bytes[7] == 0
          && bytes[8] == 0
          && bytes[9] == 0
          && bytes[10] == 0
          && bytes[11] == 0) {
        validateIpv4Bytes(new byte[] {bytes[12], bytes[13], bytes[14], bytes[15]});
      }
      // IPv4-mapped ::ffff:0:0/96
      boolean v4Mapped = true;
      for (int i = 0; i < 10; i++) {
        if (bytes[i] != 0) {
          v4Mapped = false;
          break;
        }
      }
      if (v4Mapped && (bytes[10] & 0xFF) == 0xFF && (bytes[11] & 0xFF) == 0xFF) {
        validateIpv4Bytes(new byte[] {bytes[12], bytes[13], bytes[14], bytes[15]});
      }
    }
  }

  private void validateIpv4Bytes(byte[] ipv4) {
    int a = ipv4[0] & 0xFF;
    int b = ipv4[1] & 0xFF;
    // 0.0.0.0/8, 169.254.0.0/16, 224.0.0.0/4+, 198.18.0.0/15
    if (a == 0 || (a == 169 && b == 254) || a >= 224 || (a == 198 && (b == 18 || b == 19))) {
      throw new EgressPolicyViolationException("Reserved/metadata IPv4 address forbidden");
    }
    if (!allowInsecureLocalForTests) {
      // 127.0.0.0/8, 10.0.0.0/8, 100.64.0.0/10 (CGNAT), 172.16.0.0/12, 192.168.0.0/16
      if (a == 127
          || a == 10
          || (a == 100 && b >= 64 && b <= 127)
          || (a == 172 && b >= 16 && b <= 31)
          || (a == 192 && b == 168)) {
        throw new EgressPolicyViolationException("Private/CGNAT/loopback IPv4 address forbidden");
      }
    }
  }

  private static final class ResponseTooLargeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    ResponseTooLargeException(int maxBytes) {
      super("Provider response exceeded max allowed bytes (" + maxBytes + ")");
    }
  }

  private static String readBoundedUtf8(InputStream stream, int maxBytes) throws IOException {
    if (stream == null) {
      return "";
    }
    try (InputStream in = stream) {
      ByteArrayOutputStream out = new ByteArrayOutputStream(1024);
      byte[] buf = new byte[4096];
      int total = 0;
      int read;
      while ((read = in.read(buf)) != -1) {
        total += read;
        if (total > maxBytes) {
          throw new ResponseTooLargeException(maxBytes);
        }
        out.write(buf, 0, read);
      }
      return out.toString(StandardCharsets.UTF_8);
    }
  }

  private static final class PinnedSslSocketFactory extends SSLSocketFactory {
    private final SSLSocketFactory delegate;
    private final InetAddress pinnedAddress;
    private final String sniHost;
    private final int connectTimeoutMs;

    private PinnedSslSocketFactory(
        SSLSocketFactory delegate,
        InetAddress pinnedAddress,
        String sniHost,
        int connectTimeoutMs) {
      this.delegate = delegate;
      this.pinnedAddress = pinnedAddress;
      this.sniHost = sniHost;
      this.connectTimeoutMs = connectTimeoutMs;
    }

    @Override
    public String[] getDefaultCipherSuites() {
      return delegate.getDefaultCipherSuites();
    }

    @Override
    public String[] getSupportedCipherSuites() {
      return delegate.getSupportedCipherSuites();
    }

    @Override
    public Socket createSocket(Socket s, String host, int port, boolean autoClose)
        throws IOException {
      Socket wrapped = delegate.createSocket(s, sniHost, port, autoClose);
      if (wrapped instanceof SSLSocket ssl) {
        configureTls(ssl);
      }
      return wrapped;
    }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
      Socket raw = new Socket(Proxy.NO_PROXY);
      raw.connect(new InetSocketAddress(pinnedAddress, port), connectTimeoutMs);
      Socket wrapped = delegate.createSocket(raw, sniHost, port, true);
      if (wrapped instanceof SSLSocket ssl) {
        configureTls(ssl);
      }
      return wrapped;
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
        throws IOException {
      return createSocket(host, port);
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
      return createSocket(sniHost, port);
    }

    @Override
    public Socket createSocket(
        InetAddress address, int port, InetAddress localAddress, int localPort) throws IOException {
      return createSocket(sniHost, port);
    }

    private void configureTls(SSLSocket ssl) {
      SSLParameters params = ssl.getSSLParameters();
      params.setEndpointIdentificationAlgorithm("HTTPS");
      params.setServerNames(List.of(new SNIHostName(sniHost)));
      ssl.setSSLParameters(params);
    }
  }
}
