import http from 'node:http';
import crypto from 'node:crypto';

const PORT = Number(process.env.STRIPE_SIM_PORT || 18099);
let queryMode = 'normal'; // 'normal' | 'not_found' | 'timeout'
const intents = new Map();

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
  });
}

function sendJson(res, status, obj) {
  const payload = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://127.0.0.1:${PORT}`);
  const path = url.pathname;
  const method = req.method || 'GET';
  const body = await readBody(req);

  if (path === '/_sim/health') {
    return sendJson(res, 200, { status: 'UP', mode: queryMode, intents: intents.size });
  }
  if (path === '/_sim/mode' && method === 'POST') {
    const parsed = body ? JSON.parse(body) : {};
    queryMode = parsed.mode || 'normal';
    return sendJson(res, 200, { mode: queryMode });
  }
  if (path === '/v1/payment_intents' && method === 'POST') {
    const id = 'pi_local_' + crypto.randomUUID().replace(/-/g, '').slice(0, 16);
    const record = { id, status: 'requires_confirmation', created: Math.floor(Date.now() / 1000) };
    intents.set(id, record);
    return sendJson(res, 200, record);
  }
  const confirmMatch = path.match(/^\/v1\/payment_intents\/([^/]+)\/confirm$/);
  if (confirmMatch && method === 'POST') {
    const id = confirmMatch[1];
    const record = intents.get(id) || { id };
    record.status = 'succeeded';
    intents.set(id, record);
    return sendJson(res, 200, record);
  }
  const cancelMatch = path.match(/^\/v1\/payment_intents\/([^/]+)\/cancel$/);
  if (cancelMatch && method === 'POST') {
    const id = cancelMatch[1];
    const record = intents.get(id) || { id };
    record.status = 'canceled';
    intents.set(id, record);
    return sendJson(res, 200, record);
  }
  const getMatch = path.match(/^\/v1\/payment_intents\/([^/]+)$/);
  if (getMatch && method === 'GET') {
    if (queryMode === 'not_found') {
      return sendJson(res, 404, { error: { code: 'resource_missing', message: 'No such payment_intent' } });
    }
    const id = getMatch[1];
    const record = intents.get(id) || { id, status: 'processing' };
    return sendJson(res, 200, record);
  }
  if (path === '/v1/refunds' && method === 'POST') {
    const id = 're_local_' + crypto.randomUUID().replace(/-/g, '').slice(0, 16);
    return sendJson(res, 200, { id, status: 'succeeded' });
  }
  return sendJson(res, 404, { error: 'unknown_route', path, method });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`LOCAL_STRIPE_SIM_READY http://127.0.0.1:${PORT}`);
});
