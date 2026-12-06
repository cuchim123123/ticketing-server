# Foundation Steps 1–2 evidence

The owner authorized F01, F02 and the initial F06 workflow on 28 November 2026. The source audit includes all 14 manifest hashes, the server handoff and the Java naming revision. The iBanking and Domain-Driven Hexagon reviews informed the feature-first layout and thin controller checks. The implementation applies dependencies by resolved type and class, including source references erased during compilation.

## Review decisions

| Finding | Correction |
| --- | --- |
| Maven's `dependency:go-offline` is a resolution goal. Plugin dependencies and the test provider can be loaded during the actual lifecycle. | Capture the artifact set from a clean verified lifecycle. Restore each pinned JAR and POM by SHA-256, then run the actual lifecycle offline with isolated settings. An independent service copy must pass the same build. |
| A bare ArchUnit graph cannot see unused imports or inlined constant references, and a clean project without runtime code could pass vacuously. | Pair bytecode dependency and cycle checks with attributed javac source analysis. Prove the checks with compiled positive and negative fixtures, then require the named Surefire reports. Use the real Maven compiler and Enforcer configuration for their failure probes. |
| A generic naming suffix rule would penalize domain terminology and can miss a correctly named class carrying persistence annotations. | Classify Java role from package, type and signatures. Test natural business names, record and class value objects, HTTP DTO direction and ORM placement independently. |
| The first build covers tooling before a runtime exists. | Build a metadata-only JAR in Steps 1–2. Introduce the Spring Boot BOM, bootable artifact and transport wiring with the separately gated F04 shell. |
| Parallel PowerShell downloads behaved differently across platforms and a raw web request could lose a connection. | Use bounded curl retries, resolve a single executable and verify every downloaded artifact before Maven runs. |

## Changed-file review

All paths under the pilot are relative to `services/inventory-reservation-service/`. Each row records the responsibility and the acceptance evidence for the files it covers.

| Scope | Files | Review |
| --- | --- | --- |
| F01 | Root `.editorconfig`, `.gitattributes`, `.gitignore` | Encoding, EOL and exclusions are limited to editor/build outputs and local configuration. The Git index carries the POSIX wrapper and hook executable bits. |
| F01 | `pom.xml`, `.java-version`, `mvnw`, `mvnw.cmd`, `.mvn/wrapper/maven-wrapper.properties` | Service-local version, JDK and Maven pins. The scripts are the upstream Maven Wrapper 3.3.4 only-script distribution. The Maven ZIP SHA-256 is checked on download. Fixture dependencies use test scope. |
| F01/F06 | `build-support/maven-settings.xml`, `deps-resolved.sha256`, `restore-dependencies.ps1`, `verify.ps1` | Offline Maven uses an isolated verified repository. Downloads are bounded and a failed checksum blocks execution. Required reports, archive contents and a repeatable isolated build gate acceptance. |
| F02 | `build-support/checkstyle.xml`, `test-compiler.ps1`, `test-artifact-boundary.ps1` | Strict formatting and lint configuration. Negative Maven probes verify the unchecked-cast and banned-artifact diagnostics. Scratch artifacts stay out of production packaging. |
| F02 | `PackageRole.java`, `NamingRules.java`, `LayerRules.java` | Package classification, terminology and direct dependency direction have separate responsibilities. Shared kernel references are subject to the same core restrictions. |
| F02 | `ArchitectureChecks.java`, `DependencyCycles.java`, `TransportRules.java` | Each class checks a focused part of the bytecode graph. Covered paths include cross-feature dependencies, cycles and HTTP transport signatures. |
| F02 | `JavaSources.java`, `SourceRules.java`, `ArchitectureTest.java` | Source attribution handles dependencies lost by the compiler. The production scan reports its inventory. Errors include rule IDs and the offending type, reference or file. |
| F02 | `ArchitectureFixture.java`, `FixtureRunner.java`, `RuleFixtureTest.java`, `TransportFixtureTest.java` | Synthetic types exist under temporary test roots. The fixture harness shares production predicates and treats broken fixture compilation as an error. |
| F06 | `scripts/discover-services.ps1`, `scripts/verify.ps1`, `.github/workflows/foundation.yml`, `.githooks/pre-commit` | Each service has a separate CI matrix entry. Shared-tool changes run every service. Actions are pinned by commit with read-only repository permissions. Empty discovery fails. |
| F01/F02/F06 | `README.md`, `docs/implementation/foundation-implementation-plan.md`, this record | Commands, scope, naming rules and verified implementation choices agree. |

`RuleFixtureTest.java` has 256 nonblank lines. The fixture bodies sit beside the specific rejection assertions they exercise. The rule implementations live in separate classes.

## Verification

Run `pwsh -NoProfile -File scripts/verify.ps1` from the repository root. The local acceptance runner exited 0 on Windows and Ubuntu under WSL with Eclipse Temurin 21.0.13.1+2 and Maven 3.9.12.

| Gate | Observed evidence |
| --- | --- |
| V01 | Both environments restored and checked 533 JAR/POM hashes. The offline build also succeeded from a service directory with no parent checkout. A separate tampered-digest probe was rejected. |
| V02 | Eight tests passed per build with zero failures or skips. Spotless reported no changes and Checkstyle reported zero violations. SpotBugs had no production classes to analyze. Maven emitted its expected empty-JAR warning. The archive inspection found only metadata. |
| V03 | The real scan reported zero production sources and classes for this delivery. In a disposable copy, a deliberately invalid production source produced an A1 JDBC dependency violation and an inventory of one source and one class. |
| V04 | Named architecture fixtures confirmed the positive and negative cases. The Maven probes observed the actual unchecked-cast diagnostic with `-Werror` and rejection of the transitive service artifact. |
| Initial F06 | `actionlint` exited 0 for the workflow. Discovery found both services in a two-service fixture and rejected an empty fixture. The staged diff passed `git diff --cached --check`. GitHub-hosted execution and required branch checks remain pending. |

Each OS produced identical JARs for its two isolated builds. Windows SHA-256 was `81de1ca1aff6e284f79f14e8df92384a1f783762abed4f15668cdd4660d8f66b`. Ubuntu SHA-256 was `1657dd966d53bc6ea79aefb3cfde7748e0a6fd8edc8b377678e4d37214c359a2`. Archive comparison found platform line endings in Maven-generated `pom.properties` and different ZIP permissions for the embedded POM. The reproducibility gate compares builds on the same OS and preserves Maven's standard metadata.

## Remaining gates

F04 owns the first Spring Boot process, production-class static analysis and live transport behavior. Future approved transports need fixtures for their actual framework annotations and dispatch bindings. Business terminology, immutability of object graphs, a controller's business intent and semantic infra leakage also require file review. The automated checks exercise package and type boundaries, structural conventions and known disallowed dependencies.

Detailed design blockers remain in the deferral register, including reservation acceptance and recoverability with producer fencing, physical schemas, provider finality, and API/event contracts. The selected Redis Lua authority, SQS FIFO handoff before successful `HELD`, and asynchronous DynamoDB persistence remain design constraints. [Foundation Implementation Plan](foundation-implementation-plan.md)

## Audit remediation

The follow-up closes the ten findings from the original Steps 1–2 audit. The pilot owns its private Java namespace. Dependency artifacts may not define classes in that namespace, including pure classes. A future published shared contract needs its own approved namespace and boundary rules. The Maven probes exercise owned sources, a separate clean dependency JAR and a separate JAR declaring the pilot's private namespace. [Independent audit](foundation-steps-1-2-audit.md)

| Audit finding | Correction and regression evidence |
| --- | --- |
| Private namespace supplied by a dependency | Inspect the dependency classpath and report external declarations of private types as well as references to those types from owned classes. Real Maven inputs exercise a pure external class and a JDBC-bearing wrapper. |
| Fixtures could pass with disabled or misidentified rules | Separate the exact aggregate naming assertion, bytecode-edge diagnostic and erased-import diagnostic. Run the normal Maven architecture test against disposable positive and negative production inputs. |
| HTTP can bypass use-case dispatch | Match inbound application edges to the adapter's use case. Reject outbound ports and multiple dispatch targets. Exercise both a handler and an inbound interface with HTTP payloads. |
| Foreign compiler inputs accepted | Validate the primary source root and reconcile all compiler input files with the owned source tree. Disallow source links leaving the service. Proof covers an overridden root, an additional compile root and a linked directory. |
| Nested model and CQRS names missed | Inspect named member and local declarations. A nested artificial suffix or command fails while private implementation records pass. |
| Regex and randomness misclassified | Allow reviewed regular expression types and externally supplied random generators. Reject implicit shuffle, including method references. |
| Mixed HTTP payload accepted | Validate the complete generic payload shape, including approved containers and DTO direction. |
| Package cycles missed | Use ArchUnit slices for both class and package cycles. The four-class regression forms a package cycle with an acyclic class graph. |
| Arbitrary archive metadata accepted | Allow exactly the expected manifest and Maven descriptors as file entries. The ZIP regression inserts a resource and a versioned class entry separately. |
| Standalone verification and restore overhead | Resolve settings from the active service copy, document the optional whitespace hook, and verify cached Maven bytes against the reviewed lock before an offline build. The dependency update script can reproduce or compare the lock from a clean resolution. CI selects cold-cache verification. |

The implementation covers the existing tooling pilot. Live Spring bindings and future shared artifacts have their own implementation and evidence gates.

The Windows acceptance run passed 14 tests per build with zero failures or skips and reproduced the tooling JAR in an isolated directory. The cold-cache run and the Ubuntu/WSL acceptance run also passed the full verifier before the final wrapped-payload positive fixture was added. The Maven probes rejected the foreign source roots and external namespace declarations on both operating systems.

Disposable mutations caused the expected failures when the bytecode-edge call was removed, the exact `BookingAggregate` name was exempted, and the production architecture test was disconnected from its rules. The lock generator matched all 533 entries after a clean resolution. A separate restore replaced a deliberately corrupted cache entry and verified its checksum.

## Foundation completion & business slices (29 November 2026)

- **Payment Provider Independence (`ADR-001`):** Added [ADR-001-payment-provider-independence.md](../adr/ADR-001-payment-provider-independence.md) establishing a provider-agnostic Payment Integration architecture (provider-neutral business semantics, capability-aware registry, isolated anti-corruption adapters, immutable provider identity on unresolved/collected attempts, reconciliation, and refunds; zero iBanking coupling in domain/schema/public contracts).
- **Foundation `F03`–`F07`:**
  - `F03`/`F07` local infra & probes: `infra/local/compose.yaml` (`inventory` 6-node Redis Cluster, `admission` isolated Redis, `postgres` 17.2 with isolated non-superuser DBs/roles + `btree_gist`, `aws-local` DynamoDB Local 2.5.4 + LocalStack 4.2.0 SQS/S3) and `tests/ops/{verify-infra,probe-redis,probe-postgres,probe-aws}.ps1`. Gate `V05` (`docker compose config --quiet`) passed; `V06` live container probes require a running local Docker daemon.
  - `F04`/`F05` runtime & observability shell on `services/inventory-reservation-service/`: Spring Boot `3.5.16`, private management listener (`127.0.0.1:9081`), allowlisted `health,prometheus`, `show-details: never`, graceful shutdown, W3C trace propagation, secret-redacting JSON logs (`RedactingJsonLogFormatter`), `Dockerfile`, `ConfigurationTest`, `LifecycleIT`, `ObservabilityIT`.
  - `F02`/`F06` hardening: pinned Checkstyle `10.26.1` for Java 21 pattern-matching `switch`, banned `@SuppressFBWarnings` and unbounded `Executors`, enforced exact single-use-case controller dispatch (`== 1`), fixed enum `$VALUES` array handling in `ArtifactOwnership`, enforced per-service exit checks in `scripts/verify.ps1`, and updated `foundation-archive.ps1`/`test-archive.ps1`/`verify.ps1` for executable Spring Boot fat JARs + Failsafe `*IT` reports.
- **Implemented & verified business services:**
  - `services/identity-service/` (136 main Java files, `V1__init_identity.sql`, `contracts/http/openapi/identity-service.v1.yaml`)
  - `services/event-catalog-service/` (136 main Java files, `V1__init_catalog.sql` with `btree_gist` venue non-overlap exclusion, `contracts/http/openapi/event-catalog-service.v1.yaml`)
  - `services/sales-campaign-service/` (76 main Java files, `V1__init_campaign.sql`, `contracts/http/openapi/sales-campaign-service.v1.yaml`)
  - `services/payment-integration-service/` (69 main Java files, `V1__init_payment.sql`, `contracts/http/openapi/payment-integration-service.v1.yaml`, zero hardcoded providers or fabricated payment outcomes)
- **Deferred distributed critical paths (honestly fenced, not mocked):** `O-01`–`O-09` (Redis Lua + SQS FIFO producer fencing & recovery, DynamoDB async projection, escrow transfer protocol, cross-performance grant CAS binding, live payment provider adapters/conformance, performance cancellation barrier, QR credential cryptographic lifecycle).

## Pass 1 – Pass 3 Full-System Remediation & Verification Closure (December 2026)

- **All 11 microservices implemented & verified** (`admission-service`, `api-gateway`, `booking-service`, `event-catalog-service`, `identity-service`, `inventory-reservation-service`, `payment-egress-gateway`, `payment-integration-service`, `read-projection-service`, `sales-campaign-service`, `ticketing-service`), passing GitHub Actions `Foundation` (`ubuntu-24.04`, `-ColdCache`, 12/12 jobs green).
- **Zero H2 test databases / zero `src/main` test doubles:** All 7 relational services execute real Flyway migrations (`V1..V4`) and Hibernate `ddl-auto=validate` against real `postgres:17.2-alpine` via Testcontainers; all 15 `InMemory*`/`Local*`/`InProcess*` adapters relocated to `src/test` with ArchUnit `A6` enforcement.
- **Typed contracts enforced in CI:** All 8 gRPC servers compile typed Protobuf stubs directly from `contracts/grpc/proto/*` (`0` `com.google.protobuf.Struct` in `src/main`); all 10 HTTP services maintain 100% OpenAPI 3.1.0 route parity (`93/93` operations) enforced by `scripts/verify-contracts.ps1`.
- **Canonical Verification Records:** Authoritative requirement/finding traceability and live distributed benchmark evidence live in [`../verification/traceability-matrix.md`](../verification/traceability-matrix.md) and [`../verification/live-runtime-evidence.md`](../verification/live-runtime-evidence.md).
