package ticketing.paymentegress.modules.egress.domain.policies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.InetAddress;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import ticketing.paymentegress.modules.egress.domain.exceptions.EgressPolicyViolationException;
import ticketing.paymentegress.modules.egress.infrastructure.http.JdkOutboundHttpsClient;

final class EgressSecurityHardeningTest {

  @Test
  void enforcesPort443ProviderHostBindingAndRedactsQueryStrings() {
    EgressDestinationPolicy policy =
        new EgressDestinationPolicy(
            Set.of("api.stripe.com"), Map.of("stripe", Set.of("api.stripe.com")), false, 5000);

    // Non-443 port rejected in production mode
    assertThrows(
        EgressPolicyViolationException.class,
        () ->
            policy.validateDestination("stripe", "POST", "https://api.stripe.com:8443/v1/a", 1000));

    // Unbound provider rejected
    assertThrows(
        EgressPolicyViolationException.class,
        () -> policy.validateDestination("paypal", "POST", "https://api.stripe.com/v1/a", 1000));

    // Raw IPv6 bracket rejected
    assertThrows(
        EgressPolicyViolationException.class,
        () -> policy.validateDestination("stripe", "GET", "https://[::1]/v1/a", 1000));

    var valid =
        policy.validateDestination(
            "stripe", "GET", "https://api.stripe.com/v1/charges?client_secret=sk_live_xxx", 1000);
    assertEquals("/v1/charges?[REDACTED]", valid.redactedPath());
  }

  @Test
  void blocksIpv4CgnatPrivateAndIpv6UlaNat64MappedAddresses() throws Exception {
    JdkOutboundHttpsClient client = new JdkOutboundHttpsClient(false);
    String[] blockedIps = {
      "100.64.0.1",
      "10.0.0.1",
      "172.16.0.1",
      "192.168.1.1",
      "169.254.169.254",
      "127.0.0.1",
      "fc00::1",
      "fd12:3456:789a::1",
      "fe80::1",
      "64:ff9b::169.254.169.254",
      "::ffff:127.0.0.1",
      "::1"
    };
    for (String ip : blockedIps) {
      assertThrows(
          EgressPolicyViolationException.class,
          () -> client.validateAddress(InetAddress.getByName(ip)),
          "Must block SSRF IP: " + ip);
    }
  }
}
