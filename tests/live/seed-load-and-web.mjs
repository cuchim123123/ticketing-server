#!/usr/bin/env node
/**
 * Seeds fresh published Event, Performance (50,000 GA capacity), ACTIVE Direct & Controlled
 * campaigns, Gate Operator, 50 Customer JWTs, and 60 pre-prepared Bookings (with ready
 * PaymentSessions) on the live 11-service stack for ticketing-web live verification and k6 suites.
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import { execSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const GW = (process.env.GATEWAY_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const runId = crypto.randomBytes(4).toString('hex');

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

async function pollUntil(label, fn, timeoutMs = 25_000, intervalMs = 200) {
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
  return { userId: reg.json.userId || reg.json.accountId, email, password, accessToken: login.json.accessToken };
}

function wsl(cmd) {
  return execSync(`wsl -d Ubuntu -- bash -c "${cmd.replace(/"/g, '\\"')}"`, { encoding: 'utf8' }).trim();
}

async function main() {
  console.log(`Seeding live stack at ${GW} (runId=${runId})...`);
  const admin = await registerAndLogin('Load Admin', `load-admin-${runId}@ticketing.local`, 'AdminPass123!');
  wsl(
    `docker exec ticketing-live-postgres-1 psql -U ticketing_admin -d identity_db -c ` +
    `"INSERT INTO user_roles (user_id, role_id) VALUES ('${admin.userId}', '01930000-0000-7000-8000-000000000002') ON CONFLICT DO NOTHING;"`,
  );
  const adminLogin = await httpJson(`${GW}/api/v1/auth/login`, {
    method: 'POST',
    body: { email: admin.email, password: admin.password },
  });
  admin.accessToken = adminLogin.json.accessToken;

  const gateOp = await registerAndLogin('Load Gate Op', `load-gate-${runId}@ticketing.local`, 'GatePass123!');
  const grantGate = await httpJson(`${GW}/api/v1/admin/users/${gateOp.userId}/roles/GATE_OPERATOR`, {
    method: 'PUT',
    token: admin.accessToken,
  });
  if (grantGate.status !== 200) throw new Error(`grant gate failed: ${grantGate.status} ${grantGate.text}`);

  const venue = await httpJson(`${GW}/api/v1/admin/venues`, {
    method: 'POST',
    token: admin.accessToken,
    body: { name: `Load Stadium ${runId}`, address: '99 Nguyen Hue, HCMC', timezone: 'Asia/Ho_Chi_Minh' },
  });
  const ev = await httpJson(`${GW}/api/v1/admin/events`, {
    method: 'POST',
    token: admin.accessToken,
    body: { slug: `load-concert-${runId}`, title: `Mega Flash Concert ${runId}`, description: 'High-capacity load benchmark event' },
  });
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
    body: { code: 'GA', name: 'General Admission', configuredCapacity: 50000 },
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

  // Direct high-capacity campaign (customerLimit = 5000 so 50 load VUs can reserve continuously)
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
      customerLimit: 5000,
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
      quantityCap: 50000,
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

  // Controlled campaign for waiting-room flash-sale benchmark & web E2E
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
      customerLimit: 5000,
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
      quantityCap: 50000,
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

  const numCustomers = Number(process.env.NUM_CUSTOMERS || '240');
  const numCheckouts = Number(process.env.NUM_CHECKOUTS || '60');

  // Register load customers in controlled batches of 16 so BCrypt stays smooth
  const customers = [];
  for (let start = 0; start < numCustomers; start += 16) {
    const end = Math.min(start + 16, numCustomers);
    const batch = await Promise.all(
      Array.from({ length: end - start }, (_, idx) => {
        const i = start + idx;
        return registerAndLogin(`Load Buyer ${i}`, `load-buyer-${runId}-${i}@ticketing.local`, 'BuyerPass123!');
      }),
    );
    customers.push(...batch);
  }

  // Pre-seed checkout bookings (using customers[0..numCheckouts-1]) with ready PaymentSessions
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
    if (r.status === 201) {
      checkoutPairs.push({ customerIdx: i, token: c.accessToken, reservationId: r.json.reservationId });
    }
  }

  // Wait for all seeded bookings & payment sessions to materialize automatically via SQS
  const preparedCheckouts = [];
  for (const pair of checkoutPairs) {
    const b = await pollUntil(`booking for res ${pair.reservationId}`, async () => {
      const r = await httpJson(`${GW}/api/v1/bookings`, { token: pair.token });
      return (r.json?.bookings || []).find((x) => x.reservationId === pair.reservationId) || null;
    }, 35_000);
    await pollUntil(`payment session for booking ${b.bookingId}`, async () => {
      const r = await httpJson(`${GW}/api/v1/payment-sessions/by-booking/${b.bookingId}`, { token: pair.token });
      return r.status === 200 ? r.json : null;
    }, 35_000);
    preparedCheckouts.push({ bookingId: b.bookingId, token: pair.token });
  }

  const out = {
    runId,
    gatewayUrl: GW,
    adminToken: admin.accessToken,
    gateEmail: gateOp.email,
    gatePassword: gateOp.password,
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
  const outPath = path.join(__dirname, 'load-seed.json');
  fs.writeFileSync(outPath, JSON.stringify(out, null, 2));
  console.log(
    `Seeded successfully! perfId=${perfId} directCamp=${directCampId} ctrlCamp=${ctrlCampId} ` +
    `customers=${customers.length} preparedCheckouts=${preparedCheckouts.length} -> ${outPath}`,
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
