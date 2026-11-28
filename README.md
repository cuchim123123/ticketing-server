# Ticketing server

The backend repository contains independently buildable services. The current foundation delivers the Inventory & Reservation Maven project, executable architecture rules and the initial CI workflow. The design baseline and work-package boundaries are in the [Foundation Implementation Plan](docs/implementation/foundation-implementation-plan.md).

## Verify

Install the Eclipse Temurin version recorded in the service's `.java-version` and point `JAVA_HOME` at it. Use PowerShell 7 and curl. On Linux install `unzip` and a SHA-256 command for Maven Wrapper.

```powershell
pwsh -File scripts/verify.ps1
```

The runner restores the locked Maven artifacts from Central, verifies their SHA-256 hashes, then builds offline in both the checkout and an isolated service copy. It checks strict compilation, formatting, lint, architecture fixtures, and the tooling JAR's contents and reproducibility. The artifact-boundary fixture demonstrates Maven rejecting a transitive dependency on another service's internals. The tooling JAR contains Maven metadata.

List services with `pwsh -File scripts/discover-services.ps1`. Select one using `-Service services/inventory-reservation-service` or run one gate using `-Gate V01`, `V02`, `V03` or `V04`. Each service also runs independently from its own directory:

```powershell
pwsh -File build-support/verify.ps1
```

For quick local iteration use `./mvnw -B -ntp clean verify` on Linux or `.\mvnw.cmd -B -ntp clean verify` on Windows. Use `spotless:apply` to format Java. The full PowerShell verification is the acceptance command. Opt in to the pre-commit whitespace check with `git config core.hooksPath .githooks`.

When updating Java dependencies, run the pinned wrapper with `-C clean verify` against a new Maven repository. Record each resolved JAR and POM using its repository-relative path and SHA-256 in `build-support/deps-resolved.sha256`. Use the supplied empty Maven settings for that resolution, review the changes, then rerun the full gate with the new lock.

## Architecture checks

Use feature-first Java packages and business names for domain types. The checks inspect the compiled dependency graph and attributed Java source. The fixture suite exercises both with known good and bad examples, including dependencies that the compiler can erase. The plan defines the package and naming policy in sections 5 and 7. [Foundation Implementation Plan](docs/implementation/foundation-implementation-plan.md)
