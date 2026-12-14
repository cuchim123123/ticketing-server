package ticketing.admission.modules.waitingroom.application.commands.bindgrant;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import ticketing.admission.modules.waitingroom.application.ports.outbound.AdmissionIdGenerator;
import ticketing.admission.modules.waitingroom.application.ports.outbound.GrantEvidenceSignerPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.InventoryBindingGatewayPort;
import ticketing.admission.modules.waitingroom.application.ports.outbound.WaitingRoomRepository;
import ticketing.admission.modules.waitingroom.domain.entities.AdmissionGrant;
import ticketing.admission.modules.waitingroom.domain.entities.GrantBinding;
import ticketing.admission.modules.waitingroom.domain.exceptions.AdmissionDomainException;
import ticketing.admission.modules.waitingroom.domain.valueobjects.BindingStatus;
import ticketing.admission.sharedkernel.transaction.TransactionRunner;

/**
 * ADR-03 CAS Grant Binding & Safe Rebind Protocol: - Single active binding per grant; rebind
 * transitions old binding to REVOKING first under grant row lock. - Remote Inventory RevokeBinding
 * & InstallBinding ALWAYS run OUTSIDE PostgreSQL transactions. - Rebind succeeds ONLY when old lane
 * proves UNUSED_REVOKED (blocks on ALREADY_CONSUMED / UNKNOWN). - Failed installs clean up
 * PREPARING bindings so grants never wedge.
 */
public final class BindGrantHandler {
  private final WaitingRoomRepository repository;
  private final AdmissionIdGenerator idGenerator;
  private final InventoryBindingGatewayPort inventoryGateway;
  private final GrantEvidenceSignerPort evidenceSigner;
  private final TransactionRunner transactions;
  private final Clock clock;

  public BindGrantHandler(
      WaitingRoomRepository repository,
      AdmissionIdGenerator idGenerator,
      InventoryBindingGatewayPort inventoryGateway,
      GrantEvidenceSignerPort evidenceSigner,
      TransactionRunner transactions,
      Clock clock) {
    this.repository = Objects.requireNonNull(repository, "repository required");
    this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator required");
    this.inventoryGateway = Objects.requireNonNull(inventoryGateway, "inventoryGateway required");
    this.evidenceSigner = Objects.requireNonNull(evidenceSigner, "evidenceSigner required");
    this.transactions = Objects.requireNonNull(transactions, "transactions required");
    this.clock = Objects.requireNonNull(clock, "clock required");
  }

  public BindGrantResult handle(BindGrantCommand command) {
    Objects.requireNonNull(command, "command required");
    Instant now = clock.instant();

    // Step 1 (Tx): Lock grant FOR UPDATE; if same target active, return idempotently;
    // if different target, transition old binding to REVOKING before remote revoke call!
    Step1State step1 =
        transactions.execute(
            () -> {
              AdmissionGrant grant =
                  repository
                      .findGrantForUpdate(command.grantId())
                      .orElseThrow(
                          () ->
                              new AdmissionDomainException(
                                  "GRANT_NOT_FOUND", "Grant not found: " + command.grantId()));
              grant.assertBindable(command.customerId(), now);
              Optional<GrantBinding> existing = repository.findActiveOrRevokingBinding(grant.id());
              if (existing.isPresent()) {
                GrantBinding b = existing.get();
                if (b.status() == BindingStatus.ACTIVE
                    && b.performanceId().equals(command.performanceId())
                    && b.laneId() == command.laneId()) {
                  return new Step1State(grant, b, null, true);
                }
                if (b.status() != BindingStatus.REVOKING) {
                  b.markRevoking(now);
                  b = repository.saveBinding(b);
                }
                return new Step1State(grant, null, b, false);
              }
              return new Step1State(grant, null, null, false);
            });

    if (step1.alreadyActiveSameTarget()) {
      GrantBinding b = step1.existingSameTarget();
      return new BindGrantResult(
          b.id(),
          b.grantId(),
          b.performanceId(),
          b.laneId(),
          b.bindingGeneration(),
          b.status().name(),
          b.signedEvidence(),
          step1.grant().expiresAt());
    }

    // Step 2 (OUTSIDE DB tx): If rebinding, revoke old binding at Inventory authority
    if (step1.bindingToRevoke() != null) {
      GrantBinding oldBinding = step1.bindingToRevoke();
      String revokeOutcome =
          inventoryGateway.revokeBinding(
              oldBinding.performanceId(),
              oldBinding.laneId(),
              oldBinding.laneBindingKey(),
              "REV-" + oldBinding.id());
      if ("ALREADY_CONSUMED".equals(revokeOutcome)) {
        transactions.executeVoid(
            () -> {
              AdmissionGrant lockedGrant =
                  repository
                      .findGrantForUpdate(step1.grant().id())
                      .orElseThrow(
                          () -> new AdmissionDomainException("GRANT_NOT_FOUND", "Grant missing"));
              repository
                  .findActiveOrRevokingBinding(lockedGrant.id())
                  .ifPresent(
                      b -> {
                        b.markConsumed(clock.instant());
                        repository.saveBinding(b);
                      });
              lockedGrant.markConsumed();
              repository.saveGrant(lockedGrant);
            });
        throw new AdmissionDomainException(
            "GRANT_ALREADY_CONSUMED", "Grant was already consumed on prior lane");
      }
      if (!"UNUSED_REVOKED".equals(revokeOutcome)) {
        throw new AdmissionDomainException(
            "REBIND_BLOCKED_UNKNOWN_PRIOR_ATTEMPT",
            "Cannot rebind until prior lane proves UNUSED_REVOKED (got " + revokeOutcome + ")");
      }
    }

    // Step 3 (Tx): Mark old binding REVOKED (if any) and allocate new PREPARING binding generation
    GrantBinding prepared =
        transactions.execute(
            () -> {
              Instant t = clock.instant();
              AdmissionGrant lockedGrant =
                  repository
                      .findGrantForUpdate(step1.grant().id())
                      .orElseThrow(
                          () -> new AdmissionDomainException("GRANT_NOT_FOUND", "Grant missing"));
              lockedGrant.assertBindable(command.customerId(), t);
              if (step1.bindingToRevoke() != null) {
                repository
                    .findActiveOrRevokingBinding(lockedGrant.id())
                    .ifPresent(
                        b -> {
                          b.markRevoked(t);
                          repository.saveBinding(b);
                        });
              }
              long nextGen = repository.findMaxBindingGeneration(lockedGrant.id()) + 1L;
              return repository.saveBinding(
                  new GrantBinding(
                      idGenerator.nextId(),
                      lockedGrant.id(),
                      command.performanceId(),
                      command.laneId(),
                      nextGen,
                      BindingStatus.PREPARING,
                      null,
                      t,
                      t,
                      0L));
            });

    // Step 4 (OUTSIDE DB tx): Install binding on Inventory lane & sign binding evidence
    boolean installed = false;
    try {
      installed =
          inventoryGateway.installBinding(
              prepared.performanceId(),
              prepared.laneId(),
              prepared.laneBindingKey(),
              "INST-" + prepared.id(),
              step1.grant().customerId(),
              step1.grant().campaignId(),
              step1.grant().expiresAt());
    } finally {
      if (!installed) {
        cleanupPreparingBinding(prepared);
      }
    }
    if (!installed) {
      throw new AdmissionDomainException(
          "BINDING_INSTALL_FAILED", "Inventory lane rejected binding installation");
    }
    String signedEvidence =
        evidenceSigner.signBindingEvidence(
            step1.grant().id(),
            step1.grant().campaignId(),
            step1.grant().customerId(),
            prepared.performanceId(),
            prepared.laneId(),
            prepared.bindingGeneration(),
            step1.grant().expiresAt());

    // Step 5 (Tx): Promote PREPARING -> ACTIVE with signed evidence
    GrantBinding active =
        transactions.execute(
            () -> {
              prepared.markActive(signedEvidence, clock.instant());
              return repository.saveBinding(prepared);
            });

    return new BindGrantResult(
        active.id(),
        active.grantId(),
        active.performanceId(),
        active.laneId(),
        active.bindingGeneration(),
        active.status().name(),
        active.signedEvidence(),
        step1.grant().expiresAt());
  }

  private void cleanupPreparingBinding(GrantBinding prepared) {
    // AUD-20: On ambiguous install failure/timeout, durably mark revokePending=true so the
    // background sweep guarantees Inventory revokes any phantom binding that succeeded remotely,
    // and attempt an immediate best-effort revoke right now.
    GrantBinding marked =
        transactions.execute(
            () ->
                repository
                    .findActiveOrRevokingBinding(prepared.grantId())
                    .filter(b -> b.status() == BindingStatus.PREPARING)
                    .map(
                        b -> {
                          b.markRevokedPendingRemote(clock.instant());
                          return repository.saveBinding(b);
                        })
                    .orElse(null));
    if (marked != null) {
      String outcome =
          inventoryGateway.revokeBinding(
              marked.performanceId(),
              marked.laneId(),
              marked.laneBindingKey(),
              "REV-CLEANUP-" + marked.id());
      if ("UNUSED_REVOKED".equals(outcome) || "ALREADY_CONSUMED".equals(outcome)) {
        transactions.executeVoid(
            () -> repository.clearBindingRevokePending(marked.id(), clock.instant()));
      }
    }
  }

  private record Step1State(
      AdmissionGrant grant,
      GrantBinding existingSameTarget,
      GrantBinding bindingToRevoke,
      boolean alreadyActiveSameTarget) {}
}
