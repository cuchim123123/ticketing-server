package ticketing.admission.modules.waitingroom.infrastructure.crypto;

import java.util.UUID;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;

public final class UuidAdmissionIdGenerator implements AdmissionIdGenerator {
  @Override
  public UUID nextId() {
    return UUID.randomUUID();
  }
}
