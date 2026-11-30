# Internal gRPC Contracts (`contracts/grpc/proto/`)

Authoritative synchronous internal RPC contracts per `final/01-architecture-communication.md` and `final/04-contracts-persistence-code.md`.

## Service Matrix & Caller Allowlist

| Proto Package & Service | Owner | Allowed Callers | Purpose |
|---|---|---|---|
| `ticketing.identity.v1.IdentityInternalService` | `identity-service` | `sales-campaign-service`, `admission-service`, `read-projection-service` | Eligibility inquiry, group validation, `<= 15s` authorization lease issuance, snapshot export |
| `ticketing.catalog.v1.CatalogInternalService` | `event-catalog-service` | `sales-campaign-service`, `read-projection-service`, `booking-service` | Reference & version validation, performance policy inquiry, snapshot export |
| `ticketing.campaign.v1.CampaignInternalService` | `sales-campaign-service` | `admission-service`, `inventory-reservation-service`, `read-projection-service` | Effective campaign & offer inquiry/backfill, snapshot export |
| `ticketing.admission.v1.AdmissionInternalService` | `admission-service` | `inventory-reservation-service`, `read-projection-service` | Exceptional grant/binding verification, admission snapshot export |
| `ticketing.inventory.v1.InventoryInternalService` | `inventory-reservation-service` | `booking-service`, `event-catalog-service`, `read-projection-service` | Reservation status inquiry, sealed performance reservation enumeration, snapshot export |
| `ticketing.booking.v1.BookingInternalService` | `booking-service` | `read-projection-service`, `event-catalog-service` | Commercial booking summary inquiry, snapshot export |
| `ticketing.payment.v1.PaymentInternalService` | `payment-integration-service` | `booking-service`, `event-catalog-service` | Payment session evidence and performance payment gate inquiry |
| `ticketing.ticketing.v1.TicketingInternalService` | `ticketing-service` | `booking-service`, `read-projection-service` | Entitlement & usability status inquiry, snapshot export |

## Non-Negotiable Transport Rules
- No synchronous internal gRPC call on the flash-sale Redis Lua reservation hot path.
- No business state mutation over gRPC as a substitute for durable SQS FIFO workflow commands.
- Generated Protobuf stubs remain strictly inside each service's `infrastructure/` and `presentation/grpc/` adapters — never in `domain/` or `application/`.
- All internal gRPC calls enforce explicit deadlines (`<= 2s` unary, bounded pagination for exports) and mTLS + per-method caller identity authorization.
