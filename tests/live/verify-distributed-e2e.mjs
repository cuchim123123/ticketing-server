#!/usr/bin/env node
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { execSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '../..');
const GW = (process.env.GATEWAY_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const STRIPE_SIM = (process.env.STRIPE_SIM_URL || 'http://127.0.0.1:18099').replace(/\/$/, '');
const PAYMENT_INTERNAL = (process.env.PAYMENT_INTERNAL_URL || 'http://127.0.0.1:8085').replace(/\/$/, '');
const COMPOSE_PROJECT = process.env.COMPOSE_PROJECT_NAME || 'ticketing-live';
const USE_WSL = (process.env.USE_WSL_DOCKER || (process.platform === 'win32' ? 'true' : 'false')) === 'true';
const SKIP_RESTART_FAULTS = (process.env.SKIP_RESTART_FAULTS || 'false').toLowerCase() === 'true';
const REPORT_OUT = process.env.E2E_REPORT_OUT || path.join(os.tmpdir(), 'ticketing-e2e-results.json');

const MGMT_URLS = {
  'api-gateway': process.env.GATEWAY_MGMT_URL || 'http://127.0.0.1:9080',
  'inventory-reservation-service': process.env.INVENTORY_MGMT_URL || 'http://127.0.0.1:9081',
  'identity-service': process.env.IDENTITY_MGMT_URL || 'http://127.0.0.1:9082',
  'event-catalog-service': process.env.CATALOG_MGMT_URL || 'http://127.0.0.1:9083',
  'sales-campaign-service': process.env.CAMPAIGN_MGMT_URL || 'http://127.0.0.1:9084',
  'payment-integration-service': process.env.PAYMENT_MGMT_URL || 'http://127.0.0.1:9085',
  'admission-service': process.env.ADMISSION_MGMT_URL || 'http://127.0.0.1:9086',
  'booking-service': process.env.BOOKING_MGMT_URL || 'http://127.0.0.1:9087',
  'ticketing-service': process.env.TICKETING_MGMT_URL || 'http://127.0.0.1:9088',
  'read-projection-service': process.env.PROJECTION_MGMT_URL || 'http://127.0.0.1:9089',
  'payment-egress-gateway': process.env.EGRESS_MGMT_URL || 'http://127.0.0.1:9090',
};

const results = {
  startedAt: new Date().toISOString(),
  gateway: GW,
  composeProject: COMPOSE_PROJECT,
  scenarios: [],
};

function toWslPath(winPath) {
  const m = /^([A-Za-z]):[\\/](.*)$/.exec(winPath);
  if (!m) return winPath.replace(/\\/g, '/');
  return `/mnt/${m[1].toLowerCase()}/${m[2].replace(/\\/g, '/')}`;
}

function shellExec(cmd) {
  if (USE_WSL) {
    return execSync(`wsl -d Ubuntu -- bash -c ${JSON.stringify(cmd)}`, {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
  }
  return execSync(cmd, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

async function httpJson(url, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (opts.token) headers.Authorization = `Bearer ${opts.token}`;
  if (opts.body !== undefined && !headers['Content-Type']) headers['Content-Type'] = 'application/json';
  const res = await fetch(url, {
    method: opts.method || 'GET',
    headers,
    body: opts.body !== undefined ? (typeof opts.body === 'string' ? opts.body : JSON.stringify(opts.body)) : undefined,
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

async function pollUntil(label, fn, timeoutMs = 25_000, intervalMs = 300) {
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
    console.log(`  PASS (${durationMs}ms)`, detail ? JSON.stringify(detail) : '');
    results.scenarios.push({ name, status: 'PASS', durationMs, detail });
    return detail;
  } catch (err) {
    const durationMs = Date.now() - t0;
    console.error(`  FAIL (${durationMs}ms):`, err.message);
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
  const pgContainer = `${COMPOSE_PROJECT}-postgres-1`;
  const admissionRedisContainer = `${COMPOSE_PROJECT}-redis-admission-1`;
  const invRedis1Container = `${COMPOSE_PROJECT}-redis-inv-1-1`;
  const mongoContainer = `${COMPOSE_PROJECT}-mongodb-1`;
  const awsNet = `${COMPOSE_PROJECT}_aws-local-net`;
  const repoForShell = USE_WSL ? toWslPath(REPO_ROOT) : REPO_ROOT;

  let admin, gateOp, custA, custB;
  let venueId, eventId, perfId, catVipId, catGaId;
  let ctrlCampId, ctrlOfferId, directCampId, directOfferId;
  let bookingAId, bookingAResId, persistentTicketJws;

  // 1. Identity + JWKS + Role bootstrap + Refresh rotation + Edge security guards
  await runScenario('01_identity_jwks_roles_refresh_and_edge_guards', async () => {
    const jwks = await httpJson(`${GW}/.well-known/jwks.json`);
    assert.equal(jwks.status, 200);
    assert.ok(jwks.json.keys?.length >= 1, 'JWKS must publish >=1 RS256 key');

    admin = await registerAndLogin('Bootstrap Admin', `admin-${runId}@ticketing.local`, 'AdminPass123!');
    shellExec(
      `docker exec ${pgContainer} psql -U ticketing_admin -d identity_db -c ` +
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

    const refreshed = await httpJson(`${GW}/api/v1/auth/refresh`, {
      method: 'POST',
      body: { refreshToken: custA.refreshToken },
    });
    assert.equal(refreshed.status, 200);
    custA.accessToken = refreshed.json.accessToken;
    custA.refreshToken = refreshed.json.refreshToken;

    const blockedInternal = await httpJson(`${GW}/api/v1/internal/bookings/materialize`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    assert.equal(blockedInternal.status, 403, 'Edge gateway MUST block /api/v1/internal/*');

    const sec004 = await httpJson(
      `${GW}/api/v1/bookings/00000000-0000-0000-0000-000000000001/stream?token=${encodeURIComponent(custA.accessToken)}`,
    );
    assert.ok(sec004.status === 400 || sec004.status === 401, `SEC-004 SSE query token must be rejected, got ${sec004.status}`);

    return { adminId: admin.userId, gateOpId: gateOp.userId, jwksKeys: jwks.json.keys.length, sec004Status: sec004.status };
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
    const perf = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        venueId,
        startsAt: new Date(now + 3600_000 * 6).toISOString(),
        endsAt: new Date(now + 3600_000 * 9).toISOString(),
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

    const publishedPerf = await pollUntil('performance PUBLISHED via SQS/Redis', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perfId}`);
      return r.status === 200 && r.json?.performance?.status === 'PUBLISHED' ? r.json.performance : null;
    });
    assert.equal(publishedPerf.status, 'PUBLISHED');

    const invState = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perfId}`, {
      token: admin.accessToken,
    });
    assert.equal(invState.status, 200, invState.text);
    assert.ok(invState.json.lanes?.length >= 4, 'Expected initialized lanes on 6-node Redis Cluster');
    return { perfId, catVipId, catGaId, lanes: invState.json.lanes.length };
  });

  // 3. Controlled Campaign Activation Barrier + Waiting Room + Redis FLUSHALL Rebuild
  await runScenario('03_campaign_activation_barrier_and_waiting_room', async () => {
    const now = Date.now();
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

    const directActive = await pollUntil('direct campaign ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${directCampId}`, { token: admin.accessToken });
      return r.status === 200 && r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });
    const ctrlActive = await pollUntil('controlled campaign ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${ctrlCampId}`, { token: admin.accessToken });
      return r.status === 200 && r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });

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

    shellExec(
      `docker exec ${admissionRedisContainer} redis-cli --no-auth-warning --user admission_app -a local-admission-redis-pass FLUSHALL`,
    );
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
    };
  });

  // 4. Full End-to-End Booking Saga + Continuous SSE + Last-Event-ID Replay + Payment via Egress + ES256 QR + 32-Thread Check-In
  await runScenario('04_full_saga_sse_replay_payment_egress_qr_and_32thread_checkin', async () => {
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

    const materialized = await pollUntil('Booking auto-materialized from DynamoDB outbox -> SQS', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: custA.accessToken });
      return r.status === 200 ? (r.json.bookings || []).find((b) => b.reservationId === bookingAResId) || null : null;
    });
    bookingAId = materialized.bookingId;

    await pollUntil('PaymentSession auto-prepared via SQS', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${bookingAId}`, {
        token: custA.accessToken,
      });
      return r.status === 200 ? r.json : null;
    });

    // Open continuous SSE stream through api-gateway -> read-projection-service (Bearer-only)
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

    await new Promise((r) => setTimeout(r, 600));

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

    const confirmedBooking = await pollUntil('Booking CONFIRMED + tickets AVAILABLE', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${bookingAId}`, { token: custA.accessToken });
      const b = r.json?.detail?.booking;
      return b && b.bookingStatus === 'CONFIRMED' && b.fulfillmentStatus === 'AVAILABLE' ? b : null;
    }, 30_000);
    assert.equal(confirmedBooking.bookingStatus, 'CONFIRMED');
    assert.equal(confirmedBooking.fulfillmentStatus, 'AVAILABLE');

    await pollUntil('Real SSE frames delivered through api-gateway', async () => sseFrames.length >= 1, 10_000, 200);
    sseAbort.abort();
    await sseTask;

    // Verify Last-Event-ID reconnect delivers a fresh/replayed SSE frame without error
    const replayAbort = new AbortController();
    const replayedFrames = [];
    const replayTask = (async () => {
      try {
        const resp = await fetch(`${GW}/api/v1/bookings/${bookingAId}/stream`, {
          headers: {
            Authorization: `Bearer ${custA.accessToken}`,
            Accept: 'text/event-stream',
            'Last-Event-ID': '0',
          },
          signal: replayAbort.signal,
        });
        assert.equal(resp.status, 200);
        const reader = resp.body.getReader();
        const dec = new TextDecoder();
        let buf = '';
        while (replayedFrames.length < 1) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          const parts = buf.split('\n\n');
          buf = parts.pop() || '';
          for (const p of parts) {
            if (p.trim() && !p.trim().startsWith(':')) replayedFrames.push(p.trim());
          }
        }
      } catch {
        // aborted
      }
    })();
    await pollUntil('SSE Last-Event-ID reconnect frame', async () => replayedFrames.length >= 1, 6_000, 150);
    replayAbort.abort();
    await replayTask;

    const ticketList = await httpJson(`${GW}/api/v1/tickets`, { token: custA.accessToken });
    assert.equal(ticketList.status, 200);
    const myTickets = (ticketList.json.tickets || []).filter((t) => t.bookingId === bookingAId);
    assert.equal(myTickets.length, 2, 'Expected exact cardinality of 2 issued ES256 tickets');

    const t1 = myTickets[0].ticketId;
    const t2 = myTickets[1].ticketId;
    const credResp = await httpJson(`${GW}/api/v1/tickets/${t1}/credential`, { token: custA.accessToken });
    assert.equal(credResp.status, 200);
    assert.ok((credResp.headers.get('cache-control') || '').includes('no-store'), 'SEC-003 no-store required');
    const jws = credResp.json.credential.credentialJws;

    // Save second ticket JWS to verify persistent ES256 signing key after ticketing-service restart in scenario 08
    const cred2Resp = await httpJson(`${GW}/api/v1/tickets/${t2}/credential`, { token: custA.accessToken });
    assert.equal(cred2Resp.status, 200);
    persistentTicketJws = cred2Resp.json.credential.credentialJws;

    const outsiderCred = await httpJson(`${GW}/api/v1/tickets/${t1}/credential`, { token: custB.accessToken });
    assert.equal(outsiderCred.status, 403);

    // CV-11: 32 concurrent gate check-in scans -> AT MOST ONE ADMITTED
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
      sseFramesReceived: sseFrames.length,
      sseReplayedFrames: replayedFrames.length,
      ticketsIssued: myTickets.length,
      concurrentGateAdmitted: admitted,
      concurrentGateRejected: alreadyUsed,
    };
  });

  // 5. High-Concurrency Zero-Oversell & Exact Conservation Proof on Real 6-Node Redis Cluster (CV-01)
  await runScenario('05_zero_oversell_30_concurrent_buyers_real_redis_cluster', async () => {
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
    const held = attempts.filter((a) => a.status === 201 || a.status === 202).length;
    const rejected = attempts.filter((a) => a.status === 409).length;
    const errors5xx = attempts.filter((a) => a.status === 0 || a.status >= 500).length;
    assert.equal(errors5xx, 0, 'Zero transport/5xx errors allowed under concurrent oversubscription');
    assert.ok(held > 0 && held <= 18, `CV-01 oversell! Expected 1..18 held (max dedicated remaining=18), got ${held}`);
    assert.equal(held + rejected, 30, 'Every concurrent request must resolve cleanly to 201/202 or 409');

    const invState = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perfId}`, {
      token: admin.accessToken,
    });
    assert.equal(invState.status, 200, invState.text);
    const vipBucket = invState.json.categories[catVipId];
    assert.equal(vipBucket.effectiveCapacity, 40);
    assert.equal(vipBucket.conserved, true, `Conservation violated: ${JSON.stringify(vipBucket)}`);
    assert.equal(vipBucket.sold, 2);
    assert.equal(vipBucket.held, held);
    assert.ok(vipBucket.sold + vipBucket.held <= 20, 'Dedicated offer cap 20 must NEVER be exceeded!');

    return { concurrentBuyers: 30, held, rejected, errors5xx, conserved: vipBucket.conserved };
  });

  // 6. Unpaid Withdrawal / Unknown Payment Retention / Explicit Cancel -> Safe Release (CV-07/08/23)
  await runScenario('06_unknown_payment_retention_and_safe_release', async () => {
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
    });
    await pollUntil('PaymentSession B prepared', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${bookingB.bookingId}`, {
        token: custB.accessToken,
      });
      return r.status === 200 ? r.json : null;
    });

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

    await new Promise((r) => setTimeout(r, 2000));
    const midState = await httpJson(`${GW}/api/v1/bookings/${bookingB.bookingId}`, { token: custB.accessToken });
    assert.notEqual(midState.json.detail.booking.bookingStatus, 'UNPAID_CLOSED', 'CV-07/08 violated: released while unresolved!');

    await httpJson(`${STRIPE_SIM}/_sim/mode`, { method: 'POST', body: { mode: 'normal' } });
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
    });
    assert.equal(closedUnpaid.bookingStatus, 'UNPAID_CLOSED');
    return { bookingBId: bookingB.bookingId, releaseAuthorizationId: authRel.json.releaseAuthorizationId };
  });

  // 7. Non-Empty 5-Participant Organizer Cancellation (ISS-008/009):
  //    Purchase + pay + issue real ticket on perf2 -> Organizer cancels perf2 ->
  //    All 5 participants ACK -> Paid booking auto-REFUNDED + BLOCKED -> Gate rejects previously issued QR!
  await runScenario('07_non_empty_organizer_cancellation_refunds_and_blocked_checkin', async () => {
    const now = Date.now();
    const p2 = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        venueId,
        startsAt: new Date(now + 3600_000 * 24).toISOString(),
        endsAt: new Date(now + 3600_000 * 27).toISOString(),
        lastSellableAt: new Date(now + 3600_000 * 23).toISOString(),
        checkInOpensAt: new Date(now - 600_000).toISOString(),
        checkInClosesAt: new Date(now + 3600_000 * 26).toISOString(),
        cancellationEnabled: true,
        cancellationDeadline: new Date(now + 3600_000 * 20).toISOString(),
      },
    });
    assert.equal(p2.status, 201, p2.text);
    const perf2Id = p2.json.performanceId;

    const cat2 = await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/ticket-categories`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: 'STD', name: 'Standard', configuredCapacity: 50 },
    });
    const cat2Id = cat2.json.categoryId;

    await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/publish`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    await pollUntil('perf2 PUBLISHED', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perf2Id}`);
      return r.json?.performance?.status === 'PUBLISHED' ? r.json.performance : null;
    });

    const c2 = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `Org Cancel Non-Empty Sale ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now - 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'DIRECT',
        permitTtlSeconds: 120,
        customerLimit: 4,
      },
    });
    const camp2Id = c2.json.campaign.campaignId;
    const o2 = await httpJson(`${GW}/api/v1/admin/campaigns/${camp2Id}/offers`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        performanceId: perf2Id,
        categoryId: cat2Id,
        priceAmount: 800000,
        currency: 'VND',
        inventorySourceType: 'GENERAL',
        quantityCap: 50,
      },
    });
    const offer2Id = o2.json.offer.offerId;
    await httpJson(`${GW}/api/v1/admin/campaigns/${camp2Id}/activate`, {
      method: 'POST',
      token: admin.accessToken,
      body: {},
    });
    const activeC2 = await pollUntil('camp2 ACTIVE', async () => {
      const r = await httpJson(`${GW}/api/v1/campaigns/${camp2Id}`, { token: admin.accessToken });
      return r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
    });

    // Real paid + ticketed customer on perf2 BEFORE organizer cancellation!
    const orgCancelBuyer = await registerAndLogin('OrgCancel Buyer', `orgcancel-${runId}@ticketing.local`, 'BuyerPass123!');
    const r2 = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: orgCancelBuyer.accessToken,
      headers: { 'Idempotency-Key': `orgcancel-res-${runId}` },
      body: {
        campaignId: camp2Id,
        performanceId: perf2Id,
        items: [{ offerId: offer2Id, offerVersion: activeC2.revision, quantity: 1 }],
      },
    });
    assert.equal(r2.status, 201, r2.text);

    const b2 = await pollUntil('perf2 booking materialized', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: orgCancelBuyer.accessToken });
      return (r.json?.bookings || []).find((b) => b.reservationId === r2.json.reservationId) || null;
    });
    await pollUntil('perf2 PaymentSession prepared', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${b2.bookingId}`, {
        token: orgCancelBuyer.accessToken,
      });
      return r.status === 200 ? r.json : null;
    });
    const pay2 = await httpJson(`${GW}/api/v1/bookings/${b2.bookingId}/payment-attempts`, {
      method: 'POST',
      token: orgCancelBuyer.accessToken,
      body: { preferredProviderCode: 'STRIPE', idempotencyKey: `pay-orgcancel-${runId}`, confirmImmediately: true },
    });
    assert.equal(pay2.json.collectionStatus, 'COLLECTED');

    await pollUntil('perf2 booking CONFIRMED + AVAILABLE before cancel', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${b2.bookingId}`, { token: orgCancelBuyer.accessToken });
      const b = r.json?.detail?.booking;
      return b && b.bookingStatus === 'CONFIRMED' && b.fulfillmentStatus === 'AVAILABLE' ? b : null;
    });

    const tList2 = await httpJson(`${GW}/api/v1/tickets`, { token: orgCancelBuyer.accessToken });
    const issuedTicket2 = (tList2.json.tickets || []).find((t) => t.bookingId === b2.bookingId);
    assert.ok(issuedTicket2, 'Expected issued ticket on perf2 prior to organizer cancellation');
    const cred2 = await httpJson(`${GW}/api/v1/tickets/${issuedTicket2.ticketId}/credential`, {
      token: orgCancelBuyer.accessToken,
    });
    assert.equal(cred2.status, 200);
    const issuedJws2 = cred2.json.credential.credentialJws;

    // Now organizer cancels perf2!
    const cancelRes = await httpJson(`${GW}/api/v1/admin/performances/${perf2Id}/cancel`, {
      method: 'POST',
      token: admin.accessToken,
      body: { reason: 'WEATHER_EMERGENCY' },
    });
    assert.equal(cancelRes.status, 202, cancelRes.text);

    const cancelledPerf = await pollUntil('perf2 CANCELLED after all 5 live barrier ACKs', async () => {
      const r = await httpJson(`${GW}/api/v1/performances/${perf2Id}`);
      return r.json?.performance?.status === 'CANCELLED' ? r.json.performance : null;
    }, 30_000);
    assert.equal(cancelledPerf.status, 'CANCELLED');

    // Paid booking MUST automatically reach REFUNDED + BLOCKED (ISS-008)!
    const refundedB2 = await pollUntil('perf2 paid booking auto-REFUNDED + BLOCKED', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${b2.bookingId}`, { token: orgCancelBuyer.accessToken });
      const b = r.json?.detail?.booking;
      return b && b.bookingStatus === 'REFUNDED' && b.fulfillmentStatus === 'BLOCKED' ? b : null;
    }, 30_000);
    assert.equal(refundedB2.bookingStatus, 'REFUNDED');
    assert.equal(refundedB2.fulfillmentStatus, 'BLOCKED');

    // Gate check-in with previously issued QR MUST be rejected (ISS-009)!
    const blockedScan = await httpJson(`${GW}/api/v1/gate/check-in`, {
      method: 'POST',
      token: gateOp.accessToken,
      body: { credentialJws: issuedJws2, performanceId: perf2Id },
    });
    assert.equal(blockedScan.status, 200, blockedScan.text);
    assert.equal(blockedScan.json.admitted, false, `Cancelled/blocked ticket MUST NOT be admitted: ${blockedScan.text}`);

    // Verify real storage state across DynamoDB Local, MongoDB rs0, and LocalStack S3
    const ddbCount = shellExec(
      `docker run --rm --network ${awsNet} -e AWS_ACCESS_KEY_ID=local -e AWS_SECRET_ACCESS_KEY=local -e AWS_DEFAULT_REGION=ap-southeast-1 amazon/aws-cli:2.22.35 dynamodb scan --endpoint-url http://dynamodb-local:8000 --table-name inventory_reservations --select COUNT --query Count --output text`,
    );
    const mongoBookings = shellExec(
      `docker exec ${mongoContainer} mongosh --quiet ticketing_projection --eval 'db.projection_bookings.countDocuments()'`,
    );
    const s3Objects = shellExec(
      `docker run --rm --network ${awsNet} -e AWS_ACCESS_KEY_ID=local -e AWS_SECRET_ACCESS_KEY=local -e AWS_DEFAULT_REGION=ap-southeast-1 amazon/aws-cli:2.22.35 s3 ls --recursive s3://ticketing-public-snapshots --endpoint-url http://localstack:4566 || true`,
    );
    assert.ok(Number(ddbCount) >= 20, `Expected >=20 real DynamoDB reservation items, got ${ddbCount}`);
    assert.ok(Number(mongoBookings) >= 1, `Expected >=1 real MongoDB booking projection, got ${mongoBookings}`);
    assert.ok(s3Objects.split('\n').filter(Boolean).length >= 1, 'Expected >=1 real S3 public snapshot');

    return {
      cancelledPerf2Id: perf2Id,
      refundedBookingId: b2.bookingId,
      blockedCheckInOutcome: blockedScan.json.outcomeCode,
      dynamoDbReservationItems: Number(ddbCount),
      mongoBookingProjections: Number(mongoBookings),
      s3SnapshotObjects: s3Objects.split('\n').filter(Boolean).length,
    };
  });

  // 8. Paid Customer Self-Cancellation + Persistent ES256 Key Across Restart (ISS-010) + Booking Crash Decoupling
  await runScenario('08_paid_refund_es256_restart_and_booking_crash_recovery', async () => {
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
    });
    await pollUntil('Refundable PaymentSession prepared', async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${b3.bookingId}`, {
        token: refBuyer.accessToken,
      });
      return r.status === 200 ? r.json : null;
    });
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
    });

    const cancelPaid = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}/cancel`, {
      method: 'POST',
      token: refBuyer.accessToken,
      body: { reason: 'PLANS_CHANGED' },
    });
    assert.ok(cancelPaid.status === 200 || cancelPaid.status === 202, cancelPaid.text);
    const refunded = await pollUntil('Paid booking automatically REFUNDED end-to-end', async () => {
      const r = await httpJson(`${GW}/api/v1/bookings/${b3.bookingId}`, { token: refBuyer.accessToken });
      return r.json?.detail?.booking?.bookingStatus === 'REFUNDED' ? r.json.detail.booking : null;
    });
    assert.equal(refunded.bookingStatus, 'REFUNDED');
    assert.equal(refunded.fulfillmentStatus, 'BLOCKED');

    let crashRecoveredBookingId = null;
    let es256PostRestartAdmitted = null;

    if (!SKIP_RESTART_FAULTS) {
      // Restart ticketing-service -> previously issued ticket #2 from scenario 04 MUST still validate via persisted ES256 key!
      const restartEnv = [
        `POSTGRES_PORT=${process.env.POSTGRES_PORT || '5432'}`,
        `KAFKA_PORT=${process.env.KAFKA_PORT || '19092'}`,
        `MONGO_PORT=${process.env.MONGO_PORT || '27017'}`,
        `KAFKA_RELAY_ENABLED=${process.env.KAFKA_RELAY_ENABLED || 'true'}`,
        `LIVE_BIND_ADDRESS=${process.env.LIVE_BIND_ADDRESS || '127.0.0.1'}`,
      ].join(' ');
      shellExec(`cd ${JSON.stringify(repoForShell)} && ${restartEnv} bash tests/live/restart-one-wsl.sh ticketing-service 9088`);
      const postRestartScan = await httpJson(`${GW}/api/v1/gate/check-in`, {
        method: 'POST',
        token: gateOp.accessToken,
        body: { credentialJws: persistentTicketJws, performanceId: perfId },
      });
      assert.equal(postRestartScan.status, 200, postRestartScan.text);
      assert.equal(postRestartScan.json.admitted, true, `Persistent ES256 check-in failed after restart: ${postRestartScan.text}`);
      es256PostRestartAdmitted = true;

      // Kill booking-service -> reserve while DOWN -> restart -> durable SQS materializes booking!
      const crashBuyer = await registerAndLogin('Crash Recovery Buyer', `crash-${runId}@ticketing.local`, 'CrashPass123!');
      shellExec(`OLD=$(awk '$1=="booking-service"{print $2}' /var/tmp/ticketing-live-pids.txt); [ -n "$OLD" ] && kill -9 "$OLD" || true`);
      await new Promise((r) => setTimeout(r, 1000));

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

      shellExec(`cd ${JSON.stringify(repoForShell)} && ${restartEnv} bash tests/live/restart-one-wsl.sh booking-service 9087`);
      const recoveredBooking = await pollUntil('Booking auto-materialized after booking-service restart', async () => {
        const r = await httpJson(`${GW}/api/v1/bookings`, { token: crashBuyer.accessToken });
        return (r.json?.bookings || []).find((b) => b.reservationId === rCrash.json.reservationId) || null;
      });
      crashRecoveredBookingId = recoveredBooking.bookingId;
    }

    return {
      refundedBookingId: b3.bookingId,
      es256PostRestartAdmitted,
      crashRecoveredBookingId,
      restartsSkipped: SKIP_RESTART_FAULTS,
    };
  });

  // 9. Privacy Purge (PUBLIC -> RESTRICTED, ISS-015) + Real Redis Cluster Node Pause Conservation
  await runScenario('09_privacy_restricted_purge_and_redis_cluster_node_pause', async () => {
    const grp = await httpJson(`${GW}/api/v1/admin/customer-groups`, {
      method: 'POST',
      token: admin.accessToken,
      body: { code: `VIP-${runId}`, name: `VIP Group ${runId}` },
    });
    assert.equal(grp.status, 201, grp.text);
    const groupId = grp.json.groupId || grp.json.id;

    // Create a draft PUBLIC campaign -> amend to RESTRICTED -> verify NOT leaked in public catalog snapshot
    const now = Date.now();
    const privCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
      method: 'POST',
      token: admin.accessToken,
      body: {
        name: `Privacy Purge Campaign ${runId}`,
        visibility: 'PUBLIC',
        eligibleCustomerGroupIds: [],
        startsAt: new Date(now + 60_000).toISOString(),
        endsAt: new Date(now + 3600_000 * 4).toISOString(),
        admissionMode: 'DIRECT',
        permitTtlSeconds: 120,
        customerLimit: 2,
      },
    });
    assert.equal(privCamp.status, 201, privCamp.text);
    const privCampId = privCamp.json.campaign.campaignId;

    const patchPriv = await httpJson(`${GW}/api/v1/admin/campaigns/${privCampId}`, {
      method: 'PATCH',
      token: admin.accessToken,
      body: { visibility: 'RESTRICTED', eligibleCustomerGroupIds: [groupId] },
    });
    assert.equal(patchPriv.status, 200, patchPriv.text);
    assert.equal(patchPriv.json.campaign.visibility, 'RESTRICTED');

    // Verify public catalog snapshot does NOT expose the restricted campaign
    await new Promise((r) => setTimeout(r, 1500));
    const snap = await httpJson(`${GW}/api/v1/public/catalog-snapshot`);
    assert.ok(snap.status === 200 || snap.status === 404);
    if (snap.status === 200) {
      assert.ok(!snap.text.includes(privCampId), 'ISS-015 violated: RESTRICTED campaign leaked into public snapshot!');
    }

    // Real Redis Cluster node pause & unpause fault injection -> strict conservation intact
    shellExec(`docker pause ${invRedis1Container}`);
    await new Promise((r) => setTimeout(r, 1500));
    shellExec(`docker unpause ${invRedis1Container}`);
    await new Promise((r) => setTimeout(r, 2000));

    const afterPauseInv = await httpJson(`${GW}/api/v1/admin/inventory/performances/${perfId}`, {
      token: admin.accessToken,
    });
    assert.equal(afterPauseInv.status, 200, afterPauseInv.text);
    for (const [catId, bucket] of Object.entries(afterPauseInv.json.categories || {})) {
      assert.equal(bucket.conserved, true, `Conservation violated for ${catId} after Redis pause!`);
    }

    return {
      restrictedCampaignId: privCampId,
      restrictedHiddenFromPublicSnapshot: true,
      redisNodePauseConserved: true,
    };
  });

  // 10. Live Prometheus Custom Metric Verification (ISS-017) & Zero Poison Staging Audit
  await runScenario('10_live_prometheus_metrics_and_zero_poison_audit', async () => {
    const expectedMetrics = {
      'inventory-reservation-service': [
        'ticketing_inventory_conservation_violations',
        'ticketing_inventory_journal_lag_max',
        'ticketing_inventory_outbox_pending',
        'ticketing_inventory_poison_staging_records',
        'ticketing_inventory_publisher_batches_total',
      ],
      'admission-service': ['ticketing_admission_aimd_budget', 'ticketing_admission_outstanding_permits'],
      'booking-service': ['ticketing_booking_transitions'],
      'payment-integration-service': ['ticketing_payment_attempts', 'ticketing_payment_refunds_succeeded'],
      'ticketing-service': ['ticketing_credentials_verified_available'],
      'read-projection-service': ['ticketing_projection_lag', 'ticketing_projection_sse_active_streams'],
    };

    const verifiedMetrics = [];
    for (const [svc, names] of Object.entries(expectedMetrics)) {
      const resp = await fetch(`${MGMT_URLS[svc]}/actuator/prometheus`);
      assert.equal(resp.status, 200, `Prometheus endpoint failed on ${svc}: ${resp.status}`);
      const body = await resp.text();
      for (const m of names) {
        assert.ok(body.includes(m), `Missing expected Prometheus metric '${m}' on ${svc}`);
        verifiedMetrics.push(`${svc}:${m}`);
      }
    }

    const poisonCount = Number(
      shellExec(
        `docker run --rm --network ${awsNet} -e AWS_ACCESS_KEY_ID=local -e AWS_SECRET_ACCESS_KEY=local -e AWS_DEFAULT_REGION=ap-southeast-1 amazon/aws-cli:2.22.35 dynamodb scan --endpoint-url http://dynamodb-local:8000 --table-name inventory_poison_staging --select COUNT --query Count --output text`,
      ),
    );
    assert.equal(poisonCount, 0, `Expected 0 poison staging records, got ${poisonCount}`);

    return { verifiedCustomMetrics: verifiedMetrics.length, poisonStagingCount: poisonCount };
  });

  results.finishedAt = new Date().toISOString();
  results.overall = 'PASS';
  fs.writeFileSync(REPORT_OUT, JSON.stringify(results, null, 2), { mode: 0o600 });
  console.log(`\nALL 10 LIVE DISTRIBUTED VERIFICATION SCENARIOS PASSED! Report saved to ${REPORT_OUT}`);
}

main().catch((err) => {
  results.finishedAt = new Date().toISOString();
  results.overall = 'FAIL';
  results.fatalError = err.message;
  fs.writeFileSync(REPORT_OUT, JSON.stringify(results, null, 2), { mode: 0o600 });
  process.exit(1);
});
