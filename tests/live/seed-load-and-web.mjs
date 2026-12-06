#!/usr/bin/env node
/**
 * Seeds a fresh published Event, high-capacity Performance (default 50,000 GA),
 * ACTIVE Direct & Controlled campaigns, distinct customer JWTs (for unique-buyer
 * steady-state reservation benchmarking), and pre-prepared Bookings with ready
 * PaymentSessions (for fresh checkout benchmarking).
 *
 * Security hygiene:
 *  - Writes seed file outside the tracked repo (SEED_OUT or os.tmpdir()) with 0600 permissions.
 *  - Never writes plaintext passwords to the seed JSON file.
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import { execSync } from 'node:child_process';
import path from 'node:path';

const GW = (process.env.GATEWAY_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const COMPOSE_PROJECT = process.env.COMPOSE_PROJECT_NAME || 'ticketing-live';
const PG_CONTAINER = process.env.POSTGRES_CONTAINER || `${COMPOSE_PROJECT}-postgres-1`;
const USE_WSL = (process.env.USE_WSL_DOCKER || (process.platform === 'win32' ? 'true' : 'false')) === 'true';
const runId = crypto.randomBytes(4).toString('hex');

function dockerExec(cmd) {
  if (USE_WSL) {
    return execSync(`wsl -d Ubuntu -- bash -c ${JSON.stringify(cmd)}`, { encoding: 'utf8' }).trim();
  }
  return execSync(cmd, { encoding: 'utf8' }).trim();
}

async function httpJson(url, { method = 'GET', token = null, headers = {}, body = undefined } = {}) {
  const h = { Accept: 'application/json', ...headers };
  if (token) h.Authorization = `Bearer ${token}`;
  if (body !== undefined) h['Content-Type'] = 'application/json';
  const res = await fetch(url, {
    method,
    headers: h,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : null;
  } catch {
    json = { raw: text };
  }
  return { status: res.status, json, text };
}

async function pollUntil(label, fn, timeoutMs = 30_000, intervalMs = 200) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

async function registerAndLogin(displayName, email, password) {
  const reg = await httpJson(`${GW}/api/v1/auth/register`, {
    method: 'POST',
    body: { displayName, email, password },
  });
  if (reg.status !== 201) throw new Error(`register failed: ${reg.status} ${reg.text}`);
  const login = await httpJson(`${GW}/api/v1/auth/login`, {
    method: 'POST',
    body: { email, password },
  });
  if (login.status !== 200) throw new Error(`login failed: ${login.status} ${login.text}`);
  return { userId: reg.json.userId || reg.json.accountId, email, accessToken: login.json.accessToken };
}

async function main() {
  const capacity = Number(process.env.PERFORMANCE_CAPACITY || '50000');
  const numCustomers = Number(process.env.NUM_CUSTOMERS || '600');
  const numCheckouts = Number(process.env.NUM_CHECKOUTS || '120');
  const customerLimit = Number(process.env.CUSTOMER_LIMIT || '100');

  console.log(`Seeding live stack at ${GW} (runId=${runId}, customers=${numCustomers}, checkouts=${numCheckouts})...`);

  const adminPass = `Adm!${crypto.randomBytes(12).toString('hex')}`;
  const admin = await registerAndLogin('Load Admin', `load-admin-${runId}@ticketing.local`, adminPass);
  dockerExec(
    `docker exec ${PG_CONTAINER} psql -U ticketing_admin -d identity_db -c ` +
      `"INSERT INTO user_roles (user_id, role_id) VALUES ('${admin.userId}', '01930000-0000-7000-8000-000000000002') ON CONFLICT DO NOTHING;"`,
  );
  const adminLogin = await httpJson(`${GW}/api/v1/auth/login`, {
    method: 'POST',
    body: { email: admin.email, password: adminPass },
  });
  if (adminLogin.status !== 200) throw new Error(`admin re-login failed: ${adminLogin.status}`);
  admin.accessToken = adminLogin.json.accessToken;

  const venue = await httpJson(`${GW}/api/v1/admin/venues`, {
    method: 'POST',
    token: admin.accessToken,
    body: { name: `Load Stadium ${runId}`, address: '99 Nguyen Hue, HCMC', timezone: 'Asia/Ho_Chi_Minh' },
  });
  if (venue.status !== 201) throw new Error(`venue failed: ${venue.status} ${venue.text}`);

  const ev = await httpJson(`${GW}/api/v1/admin/events`, {
    method: 'POST',
    token: admin.accessToken,
    body: { slug: `load-concert-${runId}`, title: `Mega Flash Concert ${runId}`, description: 'High-capacity load benchmark event' },
  });
  if (ev.status !== 201) throw new Error(`event failed: ${ev.status} ${ev.text}`);
  const eventId = ev.json.eventId;

  const now = Date.now();
  const perf = await httpJson(`${GW}/api/v1/admin/events/${eventId}/performances`, {
    method: 'POST',
    token: admin.accessToken,
    body: {
      venueId: venue.json.venueId,
      startsAt: new Date(now + 3600_000 * 6).toISOString(),
      endsAt: new Date(now + 3600_000 * 9).toISOString(),
      lastSellableAt: new Date(now + 3600_000 * 5).toISOString(),
      checkInOpensAt: new Date(now - 600_000).toISOString(),
      checkInClosesAt: new Date(now + 3600_000 * 8).toISOString(),
      cancellationEnabled: false,
    },
  });
  if (perf.status !== 201) throw new Error(`perf failed: ${perf.status} ${perf.text}`);
  const perfId = perf.json.performanceId;

  const catGa = await httpJson(`${GW}/api/v1/admin/performances/${perfId}/ticket-categories`, {
    method: 'POST',
    token: admin.accessToken,
    body: { code: 'GA', name: 'General Admission', configuredCapacity: capacity },
  });
  if (catGa.status !== 201) throw new Error(`catGa failed: ${catGa.status} ${catGa.text}`);
  const catGaId = catGa.json.categoryId;

  const pub = await httpJson(`${GW}/api/v1/admin/performances/${perfId}/publish`, {
    method: 'POST',
    token: admin.accessToken,
    body: {},
  });
  if (pub.status !== 202) throw new Error(`publish failed: ${pub.status} ${pub.text}`);
  await pollUntil('performance PUBLISHED', async () => {
    const r = await httpJson(`${GW}/api/v1/events/${eventId}/performances`);
    const p = (r.json?.performances || []).find((x) => x.performanceId === perfId);
    return p && p.status === 'PUBLISHED' ? p : null;
  });

  // Direct campaign targeting ONE hot offer
  const directCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
    method: 'POST',
    token: admin.accessToken,
    body: {
      name: `Direct Mega Sale ${runId}`,
      visibility: 'PUBLIC',
      eligibleCustomerGroupIds: [],
      startsAt: new Date(now - 60_000).toISOString(),
      endsAt: new Date(now + 3600_000 * 4).toISOString(),
      admissionMode: 'DIRECT',
      permitTtlSeconds: 180,
      customerLimit,
    },
  });
  const directCampId = directCamp.json.campaign.campaignId;
  const directOffer = await httpJson(`${GW}/api/v1/admin/campaigns/${directCampId}/offers`, {
    method: 'POST',
    token: admin.accessToken,
    body: {
      performanceId: perfId,
      categoryId: catGaId,
      priceAmount: 500000,
      currency: 'VND',
      inventorySourceType: 'GENERAL',
      quantityCap: capacity,
    },
  });
  const directOfferId = directOffer.json.offer.offerId;
  await httpJson(`${GW}/api/v1/admin/campaigns/${directCampId}/activate`, {
    method: 'POST',
    token: admin.accessToken,
    body: {},
  });
  const directActive = await pollUntil('direct campaign ACTIVE', async () => {
    const r = await httpJson(`${GW}/api/v1/campaigns/${directCampId}`, { token: admin.accessToken });
    return r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
  });

  // Controlled campaign for waiting-room flash-sale workload
  const ctrlCamp = await httpJson(`${GW}/api/v1/admin/events/${eventId}/campaigns`, {
    method: 'POST',
    token: admin.accessToken,
    body: {
      name: `Flash Waiting Room ${runId}`,
      visibility: 'PUBLIC',
      eligibleCustomerGroupIds: [],
      startsAt: new Date(now - 60_000).toISOString(),
      endsAt: new Date(now + 3600_000 * 4).toISOString(),
      admissionMode: 'CONTROLLED',
      queueOrderPolicy: 'RANDOMIZED_PREQUEUE_THEN_FIFO',
      prequeueOpensAt: new Date(now - 600_000).toISOString(),
      permitTtlSeconds: 180,
      customerLimit,
    },
  });
  const ctrlCampId = ctrlCamp.json.campaign.campaignId;
  const ctrlOffer = await httpJson(`${GW}/api/v1/admin/campaigns/${ctrlCampId}/offers`, {
    method: 'POST',
    token: admin.accessToken,
    body: {
      performanceId: perfId,
      categoryId: catGaId,
      priceAmount: 650000,
      currency: 'VND',
      inventorySourceType: 'GENERAL',
      quantityCap: capacity,
    },
  });
  await httpJson(`${GW}/api/v1/admin/campaigns/${ctrlCampId}/activate`, {
    method: 'POST',
    token: admin.accessToken,
    body: {},
  });
  const ctrlActive = await pollUntil('controlled campaign ACTIVE', async () => {
    const r = await httpJson(`${GW}/api/v1/campaigns/${ctrlCampId}`, { token: admin.accessToken });
    return r.json?.campaign?.status === 'ACTIVE' ? r.json.campaign : null;
  });

  // Register unique buyers in controlled batches of 16
  const buyerPass = `Buy!${crypto.randomBytes(12).toString('hex')}`;
  const customers = [];
  for (let start = 0; start < numCustomers; start += 16) {
    const end = Math.min(start + 16, numCustomers);
    const batch = await Promise.all(
      Array.from({ length: end - start }, (_, idx) => {
        const i = start + idx;
        return registerAndLogin(`Load Buyer ${i}`, `load-buyer-${runId}-${i}@ticketing.local`, buyerPass);
      }),
    );
    customers.push(...batch);
  }

  // Pre-seed distinct checkout bookings using customers[0..numCheckouts-1]
  const checkoutPairs = [];
  for (let i = 0; i < Math.min(numCheckouts, customers.length); i++) {
    const c = customers[i];
    const r = await httpJson(`${GW}/api/v1/reservations`, {
      method: 'POST',
      token: c.accessToken,
      headers: { 'Idempotency-Key': `checkout-seed-${runId}-${i}` },
      body: {
        campaignId: directCampId,
        performanceId: perfId,
        items: [{ offerId: directOfferId, offerVersion: directActive.revision, quantity: 1 }],
      },
    });
    if (r.status === 201 || r.status === 202) {
      checkoutPairs.push({ customerIdx: i, token: c.accessToken, reservationId: r.json.reservationId });
    }
  }

  const preparedCheckouts = [];
  for (const pair of checkoutPairs) {
    const b = await pollUntil(`booking for res ${pair.reservationId}`, async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: pair.token });
      return (r.json?.bookings || []).find((x) => x.reservationId === pair.reservationId) || null;
    }, 45_000);
    await pollUntil(`payment session for booking ${b.bookingId}`, async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${b.bookingId}`, { token: pair.token });
      return r.status === 200 ? r.json : null;
    }, 45_000);
    preparedCheckouts.push({ bookingId: b.bookingId, token: pair.token });
  }

  const out = {
    runId,
    gatewayUrl: GW,
    adminToken: admin.accessToken,
    eventId,
    perfId,
    catGaId,
    directCampId,
    directOfferId,
    directOfferVersion: directActive.revision,
    ctrlCampId,
    ctrlOfferId: ctrlOffer.json.offer.offerId,
    ctrlOfferVersion: ctrlActive.revision,
    customerTokens: customers.map((c) => c.accessToken),
    reservationTokens: customers.slice(numCheckouts).map((c) => c.accessToken),
    preparedCheckouts,
  };

  const outPath = process.env.SEED_OUT || path.join(os.tmpdir(), `ticketing-load-seed-${runId}.json`);
  fs.writeFileSync(outPath, JSON.stringify(out, null, 2), { mode: 0o600 });
  console.log(
    `Seeded successfully (0600)! perfId=${perfId} directCamp=${directCampId} ` +
      `uniqueReserveBuyers=${out.reservationTokens.length} preparedCheckouts=${preparedCheckouts.length} -> ${outPath}`,
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
