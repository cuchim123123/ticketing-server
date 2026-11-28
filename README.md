# Ticketing server

The backend repository contains independently buildable services. The current foundation delivers the Inventory & Reservation Maven project, executable architecture rules and the initial CI workflow. The design baseline and work-package boundaries are in the [Foundation Implementation Plan](docs/implementation/foundation-implementation-plan.md).

## Verify

Install the Eclipse Temurin version recorded in the service's `.java-version` and point `JAVA_HOME` at it. Use PowerShell 7 and curl. On Linux install `unzip` and a SHA-256 command for Maven Wrapper.

```powershell
pwsh -File scripts/verify.ps1
```

The runner verifies the SHA-256 of every locked Maven artifact as it restores it from the local cache or Central. It then builds offline in both the checkout and an isolated service copy with its own Maven settings. Use `-ColdCache` to download the full lock independently of the local cache. The gates cover strict compilation, formatting, lint, repository and package boundaries, and the tooling JAR's exact metadata entries.

List services with `pwsh -File scripts/discover-services.ps1`. Select one using `-Service services/inventory-reservation-service` or run one gate using `-Gate V01`, `V02`, `V03` or `V04`. Each service also runs independently from its own directory:

```powershell
pwsh -File build-support/verify.ps1
```

For quick local iteration use `./mvnw -B -ntp clean verify` on Linux or `.\mvnw.cmd -B -ntp clean verify` on Windows. Use `spotless:apply` to format Java. The full PowerShell verification is the acceptance command. Opt in to the pre-commit whitespace check with `git config core.hooksPath .githooks`.

After changing Maven dependencies, run `pwsh -File build-support/update-dependency-lock.ps1` inside the service. Review the generated artifact changes and run the full gate with the new lock. The generator's `-Check` mode compares the lock with a fresh resolution.

## Architecture checks

Use feature-first Java packages and business names for domain types. Maven compiler inputs must belong to the service's own `src/main/java` tree. A dependency cannot define classes in the service's private namespace. Presentation dispatches through the matching command or query handler or through an interface under `application.ports.inbound.<usecase>`. Persistence and messaging ports stay on the application and infrastructure side. The checks inspect source, bytecode, class cycles and package cycles. The verifier also exercises the production architecture test with real Maven inputs. [Foundation Implementation Plan](docs/implementation/foundation-implementation-plan.md)
