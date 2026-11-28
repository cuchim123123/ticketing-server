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
