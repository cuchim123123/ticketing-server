package ticketing.admission.modules.waitingroom.application.ports.outbound;

import java.util.UUID;

public interface AdmissionIdGenerator {
  UUID nextId();
}
