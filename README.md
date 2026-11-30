# Ticketing server

The backend repository contains independently buildable Java 21 / Spring Boot 3.5.16 services following DDD, Clean Architecture, Hexagonal Architecture, and CQRS.

## Services & Architecture Decisions

| Service | Bounded Context | Status |
| --- | --- | --- |
| `services/inventory-reservation-service/` | Inventory & Reservation (Foundation Pilot) | Foundation `F01`–`F07` shell + observability + architecture gates verified; Redis Lua / SQS FIFO / DynamoDB critical path gated on `O-01`–`O-03` |
| `services/identity-service/` | Identity & Access | Implemented & verified (`V1__init_identity.sql`, JWT auth, RBAC, customer groups, `eligibility_version`, outbox) |
| `services/event-catalog-service/` | Event Catalog | Implemented & verified (`V1__init_catalog.sql`, venues with IANA timezone, events, draft performances, half-open venue non-overlap, disjoint cancellation/check-in, ticket categories) |
| `services/sales-campaign-service/` | Sales Campaign | Implemented & verified (`V1__init_campaign.sql`, generic configurable campaigns without campaign-type enum per `CR-001`, server-side visibility without leaking group IDs, minor-unit offers, `GENERAL`/`DEDICATED` sourcing without fallback) |
| `services/payment-integration-service/` | Payment Integration | Provider-agnostic core implemented & verified per [`ADR-001`](docs/adr/ADR-001-payment-provider-independence.md) (`V1__init_payment.sql`, capability-aware provider registry, single unresolved attempt, safe-release invariant, closure tombstones, quarantine; live provider adapters gated on `O-06`/`O-07`) |

Key design records:
- [ADR-001: Payment Provider Independence](docs/adr/ADR-001-payment-provider-independence.md)
- [Foundation Implementation Plan](docs/implementation/foundation-implementation-plan.md)
- [Foundation Evidence](docs/implementation/foundation-evidence.md)
- OpenAPI contracts under `contracts/http/openapi/`
- Local infrastructure Compose topology under `infra/local/` and operational probes under `tests/ops/`

## Verify

Install the Eclipse Temurin version recorded in each service's `.java-version` and point `JAVA_HOME` at it. Use PowerShell 7 (`pwsh`) and `curl`. On Linux install `unzip` and a SHA-256 command for Maven Wrapper.

```powershell
pwsh -NoProfile -File scripts/verify.ps1
```

The runner discovers all services via `scripts/discover-services.ps1`, verifies the SHA-256 of every locked Maven artifact, builds offline in both the checkout and an isolated service copy, validates executable JAR metadata and reproducibility, and enforces strict compilation (`-Xlint:all -Werror -proc:none`), Spotless, Checkstyle `10.26.1`, SpotBugs `4.9.3.0`, ArchUnit/javac architecture rules, unit tests, and Failsafe integration tests.

Select one service or gate:

```powershell
pwsh -NoProfile -File scripts/verify.ps1 -Service services/identity-service
pwsh -NoProfile -File scripts/verify.ps1 -Gate V05
```

For quick local iteration inside a service directory, run `./mvnw -B -ntp clean verify` (Linux) or `.\mvnw.cmd -B -ntp clean verify` (Windows). Use `spotless:apply` to format Java. After changing Maven dependencies, run `pwsh -NoProfile -File build-support/update-dependency-lock.ps1` inside the service.

## Architecture checks

Every service enforces feature-first packages (`modules/<feature>/`), natural domain names without artificial suffixes (`Entity`, `Aggregate`, `VO`, `Dto`), strict core purity (zero Spring/JPA/SDK/SQL/ambient calls in `domain` and `application`), isolated single-use-case thin controllers, zero cross-feature or cross-service dependencies, zero `@SuppressWarnings`/`@SuppressFBWarnings`, and bounded thread pools.
