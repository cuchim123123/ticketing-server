package ticketing.identity.modules.account.application.ports.outbound;

import java.util.List;
import ticketing.identity.modules.account.application.models.JwkKey;

public interface JwksProvider {
  List<JwkKey> publicKeys();
}
