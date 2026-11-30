import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { execSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const GW = process.env.GATEWAY_URL || 'http://127.0.0.1:8080';
const STRIPE_SIM = process.env.STRIPE_SIM_URL || 'http://127.0.0.1:18099';
const PAYMENT_INTERNAL = process.env.PAYMENT_INTERNAL_URL || 'http://127.0.0.1:8085';
const REPORT_OUT = process.env.E2E_REPORT_OUT || path.resolve('tests/live/e2e-results.json');

const results = {
  startedAt: new Date().toISOString(),
  gateway: GW,
  scenarios: [],
  k6Seeds: {},
};

function wsl(cmd) {
  return execSync(`wsl -d Ubuntu -u root -e bash -c ${JSON.stringify(cmd)}`, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

async function httpJson(url, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (opts.token) headers.Authorization = `Bearer ${opts.token}`;
  if (opts.body && !headers['Content-Type']) headers['Content-Type'] = 'application/json';
  const res = await fetch(url, {
    method: opts.method || 'GET',
    headers,
    body: opts.body ? (typeof opts.body === 'string' ? opts.body : JSON.stringify(opts.body)) : undefined,
  });
  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = { raw: text };
  }
  return { status: res.status, headers: res.headers, json, text };
}

async function pollUntil(label, fn, timeoutMs = 20_000, intervalMs = 350) {
  const deadline = Date.now() + timeoutMs;
  let lastVal = null;
  while (Date.now() < deadline) {
    lastVal = await fn();
    if (lastVal) return lastVal;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out waiting for: ${label} (last=${JSON.stringify(lastVal)})`);
}

async function runScenario(name, fn) {
  const t0 = Date.now();
  console.log(`\n▶ [${name}]`);
  try {
    const detail = await fn();
    const durationMs = Date.now() - t0;
    console.log(`  ✅ PASS (${durationMs}ms)`, detail ? JSON.stringify(detail) : '');
    results.scenarios.push({ name, status: 'PASS', durationMs, detail });
    return detail;
  } catch (err) {
    const durationMs = Date.now() - t0;
    console.error(`  ❌ FAIL (${durationMs}ms):`, err.message);
    results.scenarios.push({ name, status: 'FAIL', durationMs, error: err.message });
    throw err;
  }
}

async function registerAndLogin(name, email, password) {
  const reg = await httpJson(`${GW}/api/v1/auth/register`, {
    method: 'POST',
    body: { displayName: name, email, password },
  });
  assert.equal(reg.status, 201, `register failed for ${email}: ${reg.status} ${reg.text}`);
  const login = await httpJson(`${GW}/api/v1/auth/login`, {
    method: 'POST',
    body: { email, password },
  });
  assert.equal(login.status, 200, `login failed for ${email}: ${login.status} ${login.text}`);
  return {
    userId: login.json.userId,
    email,
    accessToken: login.json.accessToken,
    refreshToken: login.json.refreshToken,
    roles: login.json.roles,
  };
}

async function main() {
  const runId = crypto.randomUUID().slice(0, 8);
  let admin, gateOp, custA, custB;
  let venueId, eventId, perfId, catVipId, catGaId;
  let ctrlCampId, ctrlOfferId, directCampId, directOfferId;
  let bookingAId, bookingAResId;

  // 1. Identity + JWKS + Role bootstrap + Refresh rotation
  await runScenario('01_identity_jwks_roles_and_refresh', async () => {
    const jwks = await httpJson(`${GW}/.well-known/jwks.json`);
    assert.equal(jwks.status, 200);
    assert.ok(jwks.json.keys?.length >= 1, 'JWKS must publish >=1 RS256 key');

    admin = await registerAndLogin('Bootstrap Admin', `admin-${runId}@ticketing.local`, 'AdminPass123!');
    // Seed initial ORGANIZER_ADMIN role in PostgreSQL identity_db (canonical production bootstrap)
    wsl(
      `docker exec ticketing-live-postgres-1 psql -U ticketing_admin -d identity_db -c ` +
      `"INSERT INTO user_roles (user_id, role_id) VALUES ('${admin.userId}', '01930000-0000-7000-8000-000000000002') ON CONFLICT DO NOTHING;"`,
    );
    const adminLogin = await httpJson(`${GW}/api/v1/auth/login`, {
      method: 'POST',
      body: { email: admin.email, password: 'AdminPass123!' },
    });
    assert.equal(adminLogin.status, 200);
    assert.ok(adminLogin.json.roles.includes('ORGANIZER_ADMIN'));
    admin.accessToken = adminLogin.json.accessToken;
    admin.refreshToken = adminLogin.json.refreshToken;

    gateOp = await registerAndLogin('Gate Scanner', `gate-${runId}@ticketing.local`, 'GatePass123!');
    const assignGate = await httpJson(`${GW}/api/v1/admin/users/${gateOp.userId}/roles/GATE_OPERATOR`, {
      method: 'PUT',
      token: admin.accessToken,
    });
    assert.equal(assignGate.status, 200);
    const gateLogin = await httpJson(`${GW}/api/v1/auth/login`, {
      method: 'POST',
      body: { email: gateOp.email, password: 'GatePass123!' },
    });
    gateOp.accessToken = gateLogin.json.accessToken;

    custA = await registerAndLogin('Customer Alpha', `alpha-${runId}@ticketing.local`, 'CustPass123!');
    custB = await registerAndLogin('Customer Beta', `beta-${runId}@ticketing.local`, 'CustPass123!');

    // Verify refresh rotation works through api-gateway
    const refreshed = await httpJson(`${GW}/api/v1/auth/refresh`, {
      method: 'POST',
      body: { refreshToken: custA.refreshToken },
    });
    assert.equal(refreshed.status, 200);
    custA.accessToken = refreshed.json.accessToken;
    custA.refreshToken = refreshed.json.refreshToken;

    // Verify internal routes are blocked at api-gateway edge (403)
    const blockedInternal = await httpJson(`${GW}/api/v1/internal/bookings/materialize`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    assert.equal(blockedInternal.status, 403, 'Edge gateway MUST block /api/v1/internal/*');
    return { adminId: admin.userId, gateOpId: gateOp.userId, jwksKeys: jwks.json.keys.length };
  });

  // 2. Event Catalog -> Automated SQS Publication Barrier -> Real 6-node Redis Cluster Init
  await runScenario('02_catalog_publish_barrier_real_redis_cluster', async () => {
    const venue = await httpJson(`${GW}/api/v1/admin/venues`, {
      method: 'POST',
      token: admin.accessToken,
      body: { name: `Saigon Arena ${runId}`, address: '1 Le Loi, HCMC', timezone: 'Asia/Ho_Chi_Minh' },
    });
    assert.equal(venue.status, 201, venue.text);
    venueId = venue.json.venueId;

    const ev = await httpJson(`${GW}/api/v1/admin/events`, {
      method: 'POST',
      token: admin.accessToken,
      body: { slug: `live-fest-${runId}`, title: `Live Concert ${runId}`, description: 'Enterprise GA Concert' },
    });
    assert.equal(ev.status, 201, ev.text);
    eventId = ev.json.eventId;

    const now = Date.now();
    const startsAt = new Date(now + 3600_000 * 6).toISOString();
    const endsAt = new Date(now + 3600_000 * 9).toISOString();
    // Open check-in window NOW so we can also test 32-thread live gate check-in!
    const perf = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        venueId,
        startsAt,
        endsAt,
        lastSellableAt: new Date(now + 3600_000 * 5).toISOString(),
        checkInOpensAt: new Date(now - 600_000).toISOString(),
        checkInClosesAt: new Date(now + 3600_000 * 8).toISOString(),
        cancellationEnabled: false,
      },
    });
    assert.equal(perf.status, 201, perf.text);
    perfId = perf.json.performanceId;

    const catVip = await httpJson(`${GW}/api/v1/admin/performances/${perfId}/ticket-categories`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: 'VIP', name: 'VIP Standing', configuredCapacity: 40 },
    });
    assert.equal(catVip.status, 201, catVip.text);
    catVipId = catVip.json.categoryId;

    const catGa = await httpJson(`${GW}/api/v1/admin/performances/${perfId}/ticket-categories`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: 'GA', name: 'General Admission', configuredCapacity: 200 },
    });
    assert.equal(catGa.status, 201, catGa.text);
    catGaId = catGa.json.categoryId;

    const pub = await httpJson(`${GW}/api/v1/admin/performances/${perfId}/publish`, {
      method: 'POST',
      token: admin.accessToken,
      body: { operationId: crypto.randomUUID() },
    });
    assert.equal(pub.status, 202, pub.text);

    // Wait for AUTOMATIC SQS roundtrip: catalog -> inventory-commands.fifo -> Redis Cluster Lua -> catalog-replies.fifo -> PUBLISHED!
    const publishedPerf = await pollUntil('performance PUBLISHED via real SQS/Redis', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perfId}`);
      return r.status === 200 && r.json?.performance?.status === 'PUBLISHED' ? r.json.performance : null;
    });
    assert.equal(publishedPerf.status, 'PUBLISHED');

    // Verify real Redis Cluster conservation immediately after init
    const invState = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perfId}`, {
      token: admin.accessToken,
    });
    assert.equal(invState.status, 200, invState.text);
    assert.ok(invState.json.lanes?.length === 4, 'Expected 4 initialized lanes on real 6-node Redis Cluster');
    return { perfId, catVipId, catGaId, lanes: invState.json.lanes.length };
  });

  // 3. Controlled Campaign Activation Barrier + Real Waiting Room + gRPC Grant Binding
  await runScenario('03_campaign_activation_barrier_and_waiting_room', async () => {
    const now = Date.now();
    // Create DIRECT campaign (for instant reservation + checkout saga) AND CONTROLLED campaign (for waiting room + k6)
    const directCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `General Sale ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now - 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'DIRECT',
        permitTtlSeconds: 120,
        customerLimit: 4,
      },
    });
    assert.equal(directCamp.status, 201, directCamp.text);
    directCampId = directCamp.json.campaign.campaignId;

    const directOffer = await httpJson(`${GW}/api/v1/admin/campaigns/${directCampId}/offers`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        performanceId: perfId,
        categoryId: catVipId,
        priceAmount: 1500000,
        currency: 'VND',
        inventorySourceType: 'DEDICATED',
        requestedAllocationQuantity: 20,
        quantityCap: 20,
      },
    });
    assert.equal(directOffer.status, 201, directOffer.text);
    directOfferId = directOffer.json.offer.offerId;

    const actDirect = await httpJson(`${GW}/api/v1/admin/campaigns/${directCampId}/activate`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    assert.equal(actDirect.status, 202, actDirect.text);

    // Create CONTROLLED campaign for real waiting-room barrier (INVENTORY + ADMISSION!)
    const ctrlCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `Flash Queue Sale ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now - 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'CONTROLLED',
        queueOrderPolicy: 'RANDOMIZED_PREQUEUE_THEN_FIFO',
        prequeueOpensAt: new Date(now - 600_000).toISOString(),
        permitTtlSeconds: 180,
        customerLimit: 4,
      },
    });
    assert.equal(ctrlCamp.status, 201, ctrlCamp.text);
    ctrlCampId = ctrlCamp.json.campaign.campaignId;

    const ctrlOffer = await httpJson(`${GW}/api/v1/admin/campaigns/${ctrlCampId}/offers`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        performanceId: perfId,
        categoryId: catGaId,
        priceAmount: 750000,
        currency: 'VND',
        inventorySourceType: 'GENERAL',
        quantityCap: 150,
      },
    });
    assert.equal(ctrlOffer.status, 201, ctrlOffer.text);
    ctrlOfferId = ctrlOffer.json.offer.offerId;

    const actCtrl = await httpJson(`${GW}/api/v1/admin/campaigns/${ctrlCampId}/activate`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    assert.equal(actCtrl.status, 202, actCtrl.text);

    // Wait for BOTH campaigns to become ACTIVE automatically via SQS FIFO replies from Inventory & Admission!
    const directActive = await pollUntil('direct campaign ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${directCampId}`, { token: admin.accessToken });
      return r.status === 200 && r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });
    const ctrlActive = await pollUntil('controlled campaign ACTIVE (INVENTORY + ADMISSION)', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${ctrlCampId}`, { token: admin.accessToken });
      return r.status === 200 && r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });

    // Join waiting room + verify real Admission Redis acceleration + FLUSHALL rebuild from Postgres!
    const joinRes = await httpJson(`${GW}/api/v1/waiting-rooms/${ctrlCampId}/entries`, {
      method: 'POST',
      token: custA.accessToken,
      body: {},
    });
    assert.ok(joinRes.status === 200 || joinRes.status === 201, `join failed: ${joinRes.status} ${joinRes.text}`);

    const statusBeforeFlush = await httpJson(`${GW}/api/v1/waiting-rooms/${ctrlCampId}/status`, {
      token: custA.accessToken,
    });
    assert.equal(statusBeforeFlush.status, 200, statusBeforeFlush.text);

    // Real Fault Injection: FLUSHALL on redis-admission:6389 and verify transparent rebuild from PG admission_db!
    wsl(`docker exec ticketing-live-redis-admission-1 redis-cli --no-auth-warning --user admission_app -a local-admission-redis-pass FLUSHALL`);
    const statusAfterFlush = await httpJson(`${GW}/api/v1/waiting-rooms/${ctrlCampId}/status`, {
      token: custA.accessToken,
    });
    assert.equal(statusAfterFlush.status, 200, `Admission PG rebuild failed: ${statusAfterFlush.text}`);
    assert.equal(statusAfterFlush.json.entryId, statusBeforeFlush.json.entryId);

    return {
      directCampId,
      directRevision: directActive.revision,
      ctrlCampId,
      ctrlRevision: ctrlActive.revision,
      waitingRoomEntryId: statusAfterFlush.json.entryId,
      redisFlushRebuildVerified: true,
    };
  });

  // 4. Full End-to-End Automated Booking Saga + Real SSE + Payment via Egress Gateway + ES256 QR + 32-Thread Check-In
  await runScenario('04_full_saga_sse_payment_egress_qr_and_32thread_checkin', async () => {
    const campDetail = await httpJson(`${GW}/api/v1/campaigns/${directCampId}`, { token: admin.accessToken });
    const offerVersion = campDetail.json.campaign.revision;
    const idemKey = `e2e-res-${runId}`;

    const reserveRes = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: custA.accessToken,
      headers: { 'Idempotency-Key': idemKey },
      body: {
        campaignId: directCampId,
        performanceId: perfId,
        items: [{ offerId: directOfferId, offerVersion, quantity: 2 }],
      },
    });
    assert.equal(reserveRes.status, 201, `reserve failed: ${reserveRes.status} ${reserveRes.text}`);
    bookingAResId = reserveRes.json.reservationId;

    // Idempotency replay with same key & payload MUST return identical reservationId with replayed=true!
    const replayRes = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: custA.accessToken,
      headers: { 'Idempotency-Key': idemKey },
      body: {
        campaignId: directCampId,
        performanceId: perfId,
        items: [{ offerId: directOfferId, offerVersion, quantity: 2 }],
      },
    });
    assert.equal(replayRes.status, 201);
    assert.equal(replayRes.json.reservationId, bookingAResId);
    assert.equal(replayRes.json.replayed, true);

    // Idempotency conflict with same key & DIFFERENT quantity MUST return 409!
    const conflictRes = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: custA.accessToken,
      headers: { 'Idempotency-Key': idemKey },
      body: {
        campaignId: directCampId,
        performanceId: perfId,
        items: [{ offerId: directOfferId, offerVersion, quantity: 1 }],
      },
    });
    assert.equal(conflictRes.status, 409, `expected 409 conflict, got ${conflictRes.status}`);

    // Wait for AUTOMATIC DynamoDB persistence -> outbox -> SQS booking-commands.fifo -> Booking Materialization!
    const materialized = await pollUntil('Booking auto-materialized from DynamoDB outbox -> SQS', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: custA.accessToken });
      if (r.status !== 200) return null;
      return (r.json.bookings || []).find((b) => b.reservationId === bookingAResId) || null;
    }, 25_000);
    bookingAId = materialized.bookingId;

    // Wait for AUTOMATIC PaymentSession preparation (Booking outbox -> SQS payment-commands.fifo -> Payment DB)!
    const paymentSession = await pollUntil('PaymentSession auto-prepared via SQS', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${bookingAId}`, {
        token: custA.accessToken,
      });
      return r.status === 200 ? r.json : null;
    }, 20_000);
    assert.ok(paymentSession);

    // Open REAL incremental SSE stream through api-gateway -> read-projection-service (Bearer-only!)
    const sseAbort = new AbortController();
    const sseFrames = [];
    const sseTask = (async () => {
      try {
        const resp = await fetch(`${GW}/api/v1/bookings/${bookingAId}/stream`, {
          headers: { Authorization: `Bearer ${custA.accessToken}`, Accept: 'text/event-stream' },
          signal: sseAbort.signal,
        });
        if (!resp.ok || !resp.body) return;
        const reader = resp.body.getReader();
        const dec = new TextDecoder();
        let buf = '';
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          const parts = buf.split('\n\n');
          buf = parts.pop() || '';
          for (const p of parts) {
            if (p.trim() && !p.trim().startsWith(':')) sseFrames.push(p.trim());
          }
        }
      } catch {
        // aborted on cleanup
      }
    })();

    // Give SSE subscription 600ms to attach to Redis Pub/Sub
    await new Promise((r) => setTimeout(r, 600));

    // Customer A initiates two-step Stripe payment via REAL api-gateway -> payment-integration-service -> payment-egress-gateway:8090 -> local Stripe sim!
    const payAttempt = await httpJson(`${GW}/api/v1/bookings/${bookingAId}/payment-attempts`, {
      method: 'POST',
      token: custA.accessToken,
      body: {
        preferredProviderCode: 'STRIPE',
        idempotencyKey: `pay-${bookingAId}`,
        confirmImmediately: true,
      },
    });
    assert.equal(payAttempt.status, 201, `payment attempt failed: ${payAttempt.status} ${payAttempt.text}`);
    assert.equal(payAttempt.json.collectionStatus, 'COLLECTED');

    // Wait for AUTOMATIC end-to-end saga completion:
    // Payment outbox -> SQS booking-commands.fifo -> Booking CONFIRMED -> SQS CommitReservation + IssueTickets -> Ticketing ES256 QR -> Booking AVAILABLE!
    const confirmedBooking = await pollUntil('Booking CONFIRMED + tickets AVAILABLE automatically', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${bookingAId}`, { token: custA.accessToken });
      const b = r.json?.detail?.booking;
      return b && b.bookingStatus === 'CONFIRMED' && b.fulfillmentStatus === 'AVAILABLE' ? b : null;
    }, 30_000);
    assert.equal(confirmedBooking.bookingStatus, 'CONFIRMED');
    assert.equal(confirmedBooking.fulfillmentStatus, 'AVAILABLE');

    // Wait briefly for Kafka -> Read Projection -> Redis Pub/Sub -> SSE frame delivery
    await pollUntil('Real SSE frame delivered through api-gateway', async () => sseFrames.length >= 1, 10_000, 200);
    sseAbort.abort();
    await sseTask;

    // Fetch Customer A tickets + ES256 credential (Cache-Control: no-store!)
    const ticketList = await httpJson(`${GW}/api/v1/tickets`, { token: custA.accessToken });
    assert.equal(ticketList.status, 200);
    const myTickets = (ticketList.json.tickets || []).filter((t) => t.bookingId === bookingAId);
    assert.equal(myTickets.length, 2, 'Expected exact cardinality of 2 issued ES256 tickets');

    const t1 = myTickets[0].ticketId;
    const credResp = await httpJson(`${GW}/api/v1/tickets/${t1}/credential`, { token: custA.accessToken });
    assert.equal(credResp.status, 200);
    assert.ok((credResp.headers.get('cache-control') || '').includes('no-store'), 'SEC-003 no-store required');
    const jws = credResp.json.credential.credentialJws;

    // Outsider Customer B MUST receive 403!
    const outsiderCred = await httpJson(`${GW}/api/v1/tickets/${t1}/credential`, { token: custB.accessToken });
    assert.equal(outsiderCred.status, 403);

    // CV-11: 32 concurrent gate check-in scans -> AT MOST ONE ADMITTED!
    const scans = await Promise.all(
      Array.from({ length: 32 }, () =>
        httpJson(`${GW}/api/v1/gate/check-in`, {
          method: 'POST',
          token: gateOp.accessToken,
          body: { credentialJws: jws, performanceId: perfId },
        }),
      ),
    );
    const admitted = scans.filter((s) => s.status === 200 && s.json?.admitted === true).length;
    const alreadyUsed = scans.filter((s) => s.status === 200 && s.json?.outcomeCode === 'ALREADY_USED').length;
    assert.equal(admitted, 1, `CV-11 violated! admitted=${admitted}`);
    assert.equal(alreadyUsed, 31, `Expected 31 ALREADY_USED, got ${alreadyUsed}`);

    return {
      bookingId: bookingAId,
      reservationId: bookingAResId,
      sseFramesReceived: sseFrames.length,
      ticketsIssued: myTickets.length,
      concurrentGateAdmitted: admitted,
      concurrentGateRejected: alreadyUsed,
    };
  });

  // 5. High-Concurrency Zero-Oversell & Exact Conservation Proof on Real 6-Node Redis Cluster (CV-01)
  await runScenario('05_zero_oversell_40_concurrent_buyers_real_redis_cluster', async () => {
    // Dedicated offer had cap=20, 2 already sold to CustA -> 18 remaining!
    // Register 30 distinct customers and fire 30 concurrent reservations of qty=1 simultaneously!
    const campDetail = await httpJson(`${GW}/api/v1/campaigns/${directCampId}`, { token: admin.accessToken });
    const offerVersion = campDetail.json.campaign.revision;

    const buyers = await Promise.all(
      Array.from({ length: 30 }, (_, i) =>
        registerAndLogin(`Buyer ${i}`, `buyer-${runId}-${i}@ticketing.local`, 'BuyerPass123!'),
      ),
    );
    const attempts = await Promise.all(
      buyers.map((b, i) =>
        httpJson(`${GW}/api/v1/reservations`, {
          method: 'POST',
          token: b.accessToken,
          headers: { 'Idempotency-Key': `race-${runId}-${i}` },
          body: {
            campaignId: directCampId,
            performanceId: perfId,
            items: [{ offerId: directOfferId, offerVersion, quantity: 1 }],
          },
        }),
      ),
    );
    const held = attempts.filter((a) => a.status === 201).length;
    const rejected = attempts.filter((a) => a.status === 409).length;
    const errors5xx = attempts.filter((a) => a.status >= 500).length;
    assert.equal(errors5xx, 0, 'Zero 5xx allowed under concurrent oversubscription');
    assert.ok(held > 0 && held <= 18, `CV-01 oversell! Expected 1..18 held (max dedicated remaining=18), got ${held} (rejected=${rejected})`);
    assert.equal(held + rejected, 30, 'Every concurrent request must resolve cleanly to 201 HELD or 409 INSUFFICIENT_STOCK');

    // Verify exact conservation equation C = G + sum(D) + H + S + X + T across all 4 Redis Cluster lanes!
    const invState = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perfId}`, {
      token: admin.accessToken,
    });
    assert.equal(invState.status, 200, invState.text);
    const vipBucket = invState.json.categories[catVipId];
    assert.ok(vipBucket, 'VIP category bucket missing');
    assert.equal(vipBucket.effectiveCapacity, 40);
    assert.equal(vipBucket.conserved, true, `Conservation violated: ${JSON.stringify(vipBucket)}`);
    assert.equal(vipBucket.sold, 2, 'Customer A committed 2 VIP tickets');
    assert.equal(vipBucket.held, held, `Redis held=${vipBucket.held} must match HTTP 201 held=${held}`);
    assert.ok(vipBucket.sold + vipBucket.held <= 20, 'Dedicated offer cap 20 must NEVER be exceeded!');

    // Save k6 seed tokens & IDs for load tests (use GA category with 200 capacity + fresh campaign!)
    results.k6Seeds = {
      adminToken: admin.accessToken,
      buyerTokens: buyers.slice(0, 20).map((b) => b.accessToken),
      eventId,
      perfId,
      catGaId,
      ctrlCampId,
      ctrlOfferId,
    };

    return {
      concurrentBuyers: 30,
      held,
      rejected,
      errors5xx,
      vipBucket,
      lanes: invState.json.lanes,
    };
  });

  // 6. Unpaid Withdrawal / Unknown Payment Retention / Explicit Cancel -> Safe Release (CV-07/08/23)
  await runScenario('06_unknown_payment_retention_and_safe_release', async () => {
    const campDetail = await httpJson(`${GW}/api/v1/campaigns/${ctrlCampId}`, { token: admin.accessToken });
    // Create a quick direct offer on GA for Customer B so we test unpaid withdrawal + unknown retention + safe release
    const now = Date.now();
    const safeCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `Safe Release Test ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now - 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'DIRECT',
        permitTtlSeconds: 120,
        customerLimit: 4,
      },
    });
    const safeCampId = safeCamp.json.campaign.campaignId;
    const safeOffer = await httpJson(`${GW}/api/v1/admin/campaigns/${safeCampId}/offers`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        performanceId: perfId,
        categoryId: catGaId,
        priceAmount: 500000,
        currency: 'VND',
        inventorySourceType: 'GENERAL',
        quantityCap: 100,
      },
    });
    const safeOfferId = safeOffer.json.offer.offerId;
    await httpJson(`${GW}/api/v1/admin/campaigns/${safeCampId}/activate`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    const activeSafeCamp = await pollUntil('safe release campaign ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${safeCampId}`, { token: admin.accessToken });
      return r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });

    // Expose this direct GA campaign for reservation-500rps k6 benchmark too!
    results.k6Seeds.directGaCampId = safeCampId;
    results.k6Seeds.directGaOfferId = safeOfferId;
    results.k6Seeds.directGaOfferVersion = activeSafeCamp.revision;

    // Customer B reserves 2 GA tickets
    const resB = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: custB.accessToken,
      headers: { 'Idempotency-Key': `safe-res-${runId}` },
      body: {
        campaignId: safeCampId,
        performanceId: perfId,
        items: [{ offerId: safeOfferId, offerVersion: activeSafeCamp.revision, quantity: 2 }],
      },
    });
    assert.equal(resB.status, 201, resB.text);
    const resBId = resB.json.reservationId;

    const bookingB = await pollUntil('Booking B materialized', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: custB.accessToken });
      return (r.json?.bookings || []).find((b) => b.reservationId === resBId) || null;
    }, 25_000);
    await pollUntil('PaymentSession B prepared', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${bookingB.bookingId}`, {
        token: custB.accessToken,
      });
      return r.status === 200 ? r.json : null;
    }, 20_000);

    // Initiate UNCONFIRMED attempt (PENDING) -> switch Stripe sim to 404 -> withdraw -> verify NOT prematurely released!
    const initPending = await httpJson(`${GW}/api/v1/bookings/${bookingB.bookingId}/payment-attempts`, {
      method: 'POST',
      token: custB.accessToken,
      body: { preferredProviderCode: 'STRIPE', idempotencyKey: `pend-${runId}`, confirmImmediately: false },
    });
    assert.equal(initPending.status, 201);
    assert.equal(initPending.json.attemptStatus, 'PENDING');

    await httpJson(`${STRIPE_SIM}/_sim/mode`, { method: 'POST', body: { mode: 'not_found' } });
    const withdraw = await httpJson(`${GW}/api/v1/bookings/${bookingB.bookingId}/withdraw`, {
      method: 'POST',
      token: custB.accessToken,
      body: { reason: 'CUSTOMER_WITHDREW' },
    });
    assert.equal(withdraw.status, 202);

    // Wait 2s and confirm Booking B is STILL NOT UNPAID_CLOSED while attempt is PENDING/UNKNOWN!
    await new Promise((r) => setTimeout(r, 2000));
    const midState = await httpJson(`${GW}/api/v1/bookings/${bookingB.bookingId}`, { token: custB.accessToken });
    assert.notEqual(midState.json.detail.booking.bookingStatus, 'UNPAID_CLOSED', 'CV-07/08 violated: released while unresolved!');

    // Restore Stripe simulator -> reconcile + explicit cancel via internal payment endpoint -> automatic SafeRelease -> UNPAID_CLOSED!
    await httpJson(`${STRIPE_SIM}/_sim/mode`, { method: 'POST', body: { mode: 'normal' } });
    // Trigger reconciliation & safe release through payment-integration-service internal API (simulating reconciler worker)
    const reconRes = await httpJson(`${PAYMENT_INTERNAL}/api/v1/internal/bookings/${bookingB.bookingId}/reconcile`, {
      method: 'POST',
      token: admin.accessToken,
      body: { attemptCancel: true },
    });
    assert.equal(reconRes.status, 200, reconRes.text);
    assert.equal(reconRes.json.safeForUnpaidRelease, true);

    const authRel = await httpJson(`${PAYMENT_INTERNAL}/api/v1/internal/bookings/${bookingB.bookingId}/release-authorization`, {
      method: 'POST',
      token: admin.accessToken,
      body: { reason: 'DEFINITIVELY_CANCELLED' },
    });
    assert.equal(authRel.status, 200, authRel.text);
    assert.equal(authRel.json.authorized, true);

    const closedUnpaid = await pollUntil('Booking B automatically UNPAID_CLOSED via SafeRelease', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${bookingB.bookingId}`, { token: custB.accessToken });
      return r.json?.detail?.booking?.bookingStatus === 'UNPAID_CLOSED' ? r.json.detail.booking : null;
    }, 20_000);
    assert.equal(closedUnpaid.bookingStatus, 'UNPAID_CLOSED');
    return { bookingBId: bookingB.bookingId, releaseAuthorizationId: authRel.json.releaseAuthorizationId };
  });

  // 7. 5-Participant Performance Cancellation Barrier (CV-15) + Real S3/MongoDB/DynamoDB Persistence Evidence
  await runScenario('07_five_participant_cancellation_barrier_and_real_stores', async () => {
    // Create a second performance specifically for full 5-participant cancellation barrier (leaving perfId alive for k6!)
    const now = Date.now();
    const p2 = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        venueId,
        startsAt: new Date(now + 3600_000 * 24).toISOString(),
        endsAt: new Date(now + 3600_000 * 27).toISOString(),
        lastSellableAt: new Date(now + 3600_000 * 23).toISOString(),
        checkInOpensAt: new Date(now + 3600_000 * 22).toISOString(),
        checkInClosesAt: new Date(now + 3600_000 * 26).toISOString(),
        cancellationEnabled: true,
        cancellationDeadline: new Date(now + 3600_000 * 20).toISOString(),
      },
    });
    const perf2Id = p2.json.performanceId;
    await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/ticket-categories`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: 'STD', name: 'Standard', configuredCapacity: 50 },
    });
    await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/publish`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    await pollUntil('perf2 PUBLISHED', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perf2Id}`);
      return r.json?.performance?.status === 'PUBLISHED' ? r.json.performance : null;
    });

    // Initiate Organizer Cancellation -> ALL 5 LIVE SERVICES execute barrier automatically via SQS FIFO!
    const cancelRes = await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/cancel`, {
      method: 'POST',
      token: admin.accessToken,
      body: { reason: 'WEATHER_EMERGENCY' },
    });
    assert.equal(cancelRes.status, 202, cancelRes.text);

    const cancelledPerf = await pollUntil('perf2 CANCELLED after all 5 live barrier ACKs', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perf2Id}`);
      return r.json?.performance?.status === 'CANCELLED' ? r.json.performance : null;
    }, 25_000);
    assert.equal(cancelledPerf.status, 'CANCELLED');

    // Verify REAL storage state across DynamoDB Local, MongoDB rs0, and LocalStack S3!
    const ddbCount = wsl(
      `docker run --rm --network ticketing-live_aws-local-net -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=ap-southeast-1 amazon/aws-cli:2.22.35 dynamodb scan --endpoint-url http://dynamodb-local:8000 --table-name inventory_reservations --select COUNT --query Count --output text`,
    );
    const mongoBookings = wsl(
      `docker exec ticketing-live-mongodb-1 mongosh --quiet ticketing_projection --eval 'db.projection_bookings.countDocuments()'`,
    );
    const s3Objects = wsl(
      `docker run --rm --network ticketing-live_aws-local-net -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=ap-southeast-1 amazon/aws-cli:2.22.35 s3 ls --recursive s3://ticketing-public-snapshots --endpoint-url http://localstack:4566 || true`,
    );
    assert.ok(Number(ddbCount) >= 20, `Expected >=20 real DynamoDB reservation items, got ${ddbCount}`);
    assert.ok(Number(mongoBookings) >= 1, `Expected >=1 real MongoDB booking projection, got ${mongoBookings}`);
    assert.ok(s3Objects.split('\n').filter(Boolean).length >= 1, 'Expected >=1 real S3 public snapshot');
    return {
      cancelledPerf2Id: perf2Id,
      dynamoDbReservationItems: Number(ddbCount),
      mongoBookingProjections: Number(mongoBookings),
      s3SnapshotObjects: s3Objects.split('\n').filter(Boolean).length,
    };
  });

  // 8. Paid Cancellation Refund (CV-10/24) + Process Crash/Restart Decoupling + Redis Cluster Node Pause Fault Injection
  await runScenario('08_paid_refund_process_crash_and_redis_node_pause_fault_injection', async () => {
    // 8A. Paid customer cancellation -> irreversible entitlement block -> full refund via egress gateway -> REFUNDED
    const now = Date.now();
    const p3 = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        venueId,
        startsAt: new Date(now + 3600_000 * 12).toISOString(),
        endsAt: new Date(now + 3600_000 * 15).toISOString(),
        lastSellableAt: new Date(now + 3600_000 * 10).toISOString(),
        checkInOpensAt: new Date(now + 3600_000 * 8).toISOString(),
        checkInClosesAt: new Date(now + 3600_000 * 14).toISOString(),
        cancellationEnabled: true,
        cancellationDeadline: new Date(now + 3600_000 * 6).toISOString(),
      },
    });
    const perf3Id = p3.json.performanceId;
    const cat3 = await httpJson(`${GW}/api/v1/admin/performances/${perf3Id}/ticket-categories`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: 'REF', name: 'Refundable', configuredCapacity: 40 },
    });
    const cat3Id = cat3.json.categoryId;
    await httpJson(`${GW}/api/v1/admin/performances/${perf3Id}/publish`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    await pollUntil('perf3 PUBLISHED', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perf3Id}`);
      return r.json?.performance?.status === 'PUBLISHED' ? r.json.performance : null;
    });
    const c3 = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `Refundable Sale ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now - 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'DIRECT',
        permitTtlSeconds: 120,
        customerLimit: 4,
      },
    });
    const camp3Id = c3.json.campaign.campaignId;
    const o3 = await httpJson(`${GW}/api/v1/admin/campaigns/${camp3Id}/offers`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        performanceId: perf3Id,
        categoryId: cat3Id,
        priceAmount: 900000,
        currency: 'VND',
        inventorySourceType: 'GENERAL',
        quantityCap: 40,
      },
    });
    const offer3Id = o3.json.offer.offerId;
    await httpJson(`${GW}/api/v1/admin/campaigns/${camp3Id}/activate`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    const activeC3 = await pollUntil('camp3 ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${camp3Id}`, { token: admin.accessToken });
      return r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });

    const refBuyer = await registerAndLogin('Refund Buyer', `refund-${runId}@ticketing.local`, 'RefPass123!');
    const r3 = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: refBuyer.accessToken,
      headers: { 'Idempotency-Key': `ref-res-${runId}` },
      body: {
        campaignId: camp3Id,
        performanceId: perf3Id,
        items: [{ offerId: offer3Id, offerVersion: activeC3.revision, quantity: 1 }],
      },
    });
    assert.equal(r3.status, 201, r3.text);
    const b3 = await pollUntil('Refundable booking materialized', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: refBuyer.accessToken });
      return (r.json?.bookings || []).find((b) => b.reservationId === r3.json.reservationId) || null;
    }, 20_000);
    await pollUntil('Refundable PaymentSession prepared', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${b3.bookingId}`, {
        token: refBuyer.accessToken,
      });
      return r.status === 200 ? r.json : null;
    }, 15_000);
    const pay3 = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}/payment-attempts`, {
      method: 'POST',
      token: refBuyer.accessToken,
      body: { preferredProviderCode: 'STRIPE', idempotencyKey: `pay-ref-${runId}`, confirmImmediately: true },
    });
    assert.equal(pay3.json.collectionStatus, 'COLLECTED');
    await pollUntil('Booking 3 CONFIRMED + AVAILABLE', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}`, { token: refBuyer.accessToken });
      const b = r.json?.detail?.booking;
      return b && b.bookingStatus === 'CONFIRMED' && b.fulfillmentStatus === 'AVAILABLE' ? b : null;
    }, 20_000);

    // Customer cancels paid booking -> auto BlockBookingEntitlement -> auto RequestFullRefund -> auto RefundSettled -> REFUNDED!
    const cancelPaid = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}/cancel`, {
      method: 'POST',
      token: refBuyer.accessToken,
      body: { reason: 'PLANS_CHANGED' },
    });
    assert.ok(cancelPaid.status === 200 || cancelPaid.status === 202, cancelPaid.text);
    const refunded = await pollUntil('Paid booking automatically REFUNDED end-to-end', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}`, { token: refBuyer.accessToken });
      return r.json?.detail?.booking?.bookingStatus === 'REFUNDED' ? r.json.detail.booking : null;
    }, 25_000);
    assert.equal(refunded.bookingStatus, 'REFUNDED');
    assert.equal(refunded.fulfillmentStatus, 'BLOCKED');

    // 8B. Real Process Crash & Recovery: Kill booking-service, reserve while booking-service is DOWN, restart, verify zero loss!
    const crashBuyer = await registerAndLogin('Crash Recovery Buyer', `crash-${runId}@ticketing.local`, 'CrashPass123!');
    wsl(`OLD=$(awk '$1=="booking-service"{print $2}' /var/tmp/ticketing-live-pids.txt); [ -n "$OLD" ] && kill -9 "$OLD" || true`);
    await new Promise((r) => setTimeout(r, 1000));

    // Hot path MUST stay 100% available even while booking-service is crashed!
    const rCrash = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: crashBuyer.accessToken,
      headers: { 'Idempotency-Key': `crash-res-${runId}` },
      body: {
        campaignId: camp3Id,
        performanceId: perf3Id,
        items: [{ offerId: offer3Id, offerVersion: activeC3.revision, quantity: 1 }],
      },
    });
    assert.equal(rCrash.status, 201, `Hot path must succeed while booking-service is DOWN: ${rCrash.status} ${rCrash.text}`);

    // Restart booking-service -> verify durable SQS handoff automatically materializes the booking!
    wsl(`cd '/mnt/f/Desktop/Ticket App/ticketing-server' && bash tests/live/restart-one-wsl.sh booking-service 9087`);
    const recoveredBooking = await pollUntil('Booking auto-materialized after booking-service crash & restart', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: crashBuyer.accessToken });
      return (r.json?.bookings || []).find((b) => b.reservationId === rCrash.json.reservationId) || null;
    }, 25_000);
    assert.equal(recoveredBooking.reservationId, rCrash.json.reservationId);

    // 8C. Real Redis Cluster Node Pause & Recovery -> verify zero acknowledged reservation loss & strict conservation!
    wsl(`docker pause ticketing-live-redis-inv-1-1`);
    await new Promise((r) => setTimeout(r, 2000));
    wsl(`docker unpause ticketing-live-redis-inv-1-1`);
    await new Promise((r) => setTimeout(r, 2000));
    const afterPauseInv = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perf3Id}`, {
      token: admin.accessToken,
    });
    assert.equal(afterPauseInv.status, 200, afterPauseInv.text);
    assert.equal(afterPauseInv.json.categories[cat3Id].conserved, true);

    return {
      refundedBookingId: b3.bookingId,
      refundedStatus: refunded.bookingStatus,
      crashRecoveredBookingId: recoveredBooking.bookingId,
      redisNodePauseConserved: afterPauseInv.json.categories[cat3Id].conserved,
    };
  });

  results.finishedAt = new Date().toISOString();
  results.overall = 'PASS';
  fs.writeFileSync(REPORT_OUT, JSON.stringify(results, null, 2));
  console.log(`\n🎉 ALL 8 LIVE DISTRIBUTED VERIFICATION SCENARIOS PASSED! Report saved to ${REPORT_OUT}`);
}

main().catch((err) => {
  results.finishedAt = new Date().toISOString();
  results.overall = 'FAIL';
  results.fatalError = err.message;
  fs.writeFileSync(REPORT_OUT, JSON.stringify(results, null, 2));
  process.exit(1);
});
