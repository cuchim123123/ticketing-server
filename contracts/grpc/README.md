# Internal gRPC Contracts (`contracts/grpc/proto/`)

All internal synchronous service-to-service RPCs are compiled directly from the 8 canonical `.proto` definitions under `contracts/grpc/proto/*/v1/*.proto` using `io.github.ascopes:protobuf-maven-plugin:5.1.13` (`com.google.protobuf:protoc:4.29.3`, `io.grpc:protoc-gen-grpc-java:1.70.0`).

## Non-Negotiable Transport & Security Rules (`ADR-009` / `O-10`)

- **Zero untyped `com.google.protobuf.Struct`:** Enforced across all 11 services via ArchUnit (`ArchitectureChecks#inspectUntypedProtobufStruct`, verified by negative `RuleFixtureTest`).
- **Configurable bind host:** Every server binds `GRPC_BIND_ADDRESS` (default `127.0.0.1` locally; `0.0.0.0` inside private VPC/ECS subnets).
- **Caller authentication:** Every gRPC server validates `X-Internal-Auth` metadata (`GRPC_INTERNAL_AUTH_TOKEN`) via a `ServerInterceptor` (fail-closed `UNAUTHENTICATED` on missing/mismatched token; AWS VPC ECS adds mTLS/SG isolation).
- **Strict unary deadlines:** All internal clients enforce `<= 2s` unary deadlines (`withDeadlineAfter(2, TimeUnit.SECONDS)`).
- **No raw QR credential exposure:** `ticketing.v1.TicketingInternalService` intentionally exposes **only** paginated `ExportEntitlementSnapshot` (never live ES256 QR JWS payloads).

## Service Matrix & Verified Contract Tests

| Service | Proto File | Default Port | Generated Stub Contract Test |
|---|---|---|---|
| `inventory-reservation-service` | `inventory/v1/inventory_internal.proto` | `9181` | `InventoryGrpcContractTest` |
| `identity-service` | `identity/v1/identity_internal.proto` | `9182` | `IdentityGrpcContractTest` |
| `event-catalog-service` | `catalog/v1/catalog_internal.proto` | `9183` | `CatalogGrpcContractTest` |
| `sales-campaign-service` | `campaign/v1/campaign_internal.proto` | `9184` | `CampaignGrpcContractTest` |
| `payment-integration-service` | `payment/v1/payment_internal.proto` | `9185` | `PaymentGrpcContractTest` |
| `admission-service` | `admission/v1/admission_internal.proto` | `9186` | `AdmissionGrpcContractTest` |
| `booking-service` | `booking/v1/booking_internal.proto` | `9187` | `BookingGrpcContractTest` |
| `ticketing-service` | `ticketing/v1/ticketing_internal.proto` | `9188` | `TicketingGrpcContractTest` |
