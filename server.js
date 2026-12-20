'use strict';

const crypto = require('crypto');
const http = require('http');
const path = require('path');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const MAX_REQUESTS_PER_BIN = Number(process.env.MAX_REQUESTS_PER_BIN || 100);
const MAX_BODY_SIZE = process.env.MAX_BODY_SIZE || '1mb';

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

// binId -> { id, createdAt, requests: [] }
const bins = new Map();
// binId -> Set<WebSocket>
const subscribers = new Map();

function createBin(customId) {
  const id = customId || crypto.randomBytes(5).toString('hex');
  if (!bins.has(id)) {
    bins.set(id, {
      id,
      createdAt: new Date().toISOString(),
      requests: [],
    });
  }
  return bins.get(id);
}

function broadcast(binId, payload) {
  const clients = subscribers.get(binId);
  if (!clients) return;
  const serialized = JSON.stringify(payload);
  for (const ws of clients) {
    if (ws.readyState === ws.OPEN) {
      ws.send(serialized);
    }
  }
}

app.use(express.static(path.join(__dirname, 'public')));

// API routes use JSON parser
app.use('/api', express.json({ limit: MAX_BODY_SIZE }));

app.post('/api/bins', (req, res) => {
  const bin = createBin();
  res.status(201).json({
    id: bin.id,
    createdAt: bin.createdAt,
    hookPath: `/hook/${bin.id}`,
  });
});

app.get('/api/bins/:binId', (req, res) => {
  const bin = createBin(req.params.binId);
  res.json(bin);
});

app.delete('/api/bins/:binId/requests', (req, res) => {
  const bin = bins.get(req.params.binId);
  if (!bin) return res.status(404).json({ error: 'Bin not found' });
  bin.requests = [];
  broadcast(bin.id, { type: 'cleared', binId: bin.id });
  res.json({ ok: true });
});

app.post('/api/bins/:binId/replay/:reqId', async (req, res) => {
  const bin = bins.get(req.params.binId);
  if (!bin) return res.status(404).json({ error: 'Bin not found' });

  const captured = bin.requests.find((r) => r.id === req.params.reqId);
  if (!captured) return res.status(404).json({ error: 'Request not found' });

  const targetUrl = req.body && req.body.targetUrl;
  if (!targetUrl || !/^https?:\/\//i.test(targetUrl)) {
    return res.status(400).json({ error: 'Valid http(s) targetUrl required' });
  }

  const forwardHeaders = {};
  const hopByHop = new Set(['host', 'connection', 'content-length', 'accept-encoding']);
  for (const [k, v] of Object.entries(captured.headers)) {
    if (!hopByHop.has(k.toLowerCase()) && typeof v === 'string') {
      forwardHeaders[k] = v;
    }
  }
  forwardHeaders['x-replayed-by'] = 'webhook-lab';

  const start = Date.now();
  try {
    const fetchOpts = {
      method: captured.method,
      headers: forwardHeaders,
    };
    if (!['GET', 'HEAD'].includes(captured.method) && captured.rawBody) {
      fetchOpts.body = captured.rawBody;
    }

    const upstream = await fetch(targetUrl, fetchOpts);
    const text = await upstream.text();
    const latencyMs = Date.now() - start;

    return res.json({
      ok: upstream.ok,
      status: upstream.status,
      statusText: upstream.statusText,
      latencyMs,
      bodyPreview: text.slice(0, 2000),
    });
  } catch (err) {
    return res.status(502).json({
      ok: false,
      error: err.message,
      latencyMs: Date.now() - start,
    });
  }
});

// Capture any method and raw payload on /hook/:binId
app.all(
  ['/hook/:binId', '/hook/:binId/*'],
  express.raw({ type: '*/*', limit: MAX_BODY_SIZE }),
  (req, res) => {
    const bin = createBin(req.params.binId);
    const rawBody = Buffer.isBuffer(req.body) ? req.body.toString('utf8') : '';
    let jsonBody = null;
    try {
      if (rawBody) jsonBody = JSON.parse(rawBody);
    } catch {
      jsonBody = null;
    }

    const entry = {
      id: crypto.randomBytes(6).toString('hex'),
      timestamp: new Date().toISOString(),
      method: req.method,
      path: req.originalUrl,
      ip: req.headers['x-forwarded-for'] || req.socket.remoteAddress || '',
      query: req.query,
      headers: req.headers,
      sizeBytes: Buffer.byteLength(rawBody, 'utf8'),
      rawBody,
      jsonBody,
    };

    bin.requests.unshift(entry);
    if (bin.requests.length > MAX_REQUESTS_PER_BIN) {
      bin.requests.length = MAX_REQUESTS_PER_BIN;
    }

    broadcast(bin.id, { type: 'request', binId: bin.id, request: entry });
    res.status(200).json({ received: true, binId: bin.id, requestId: entry.id });
  }
);

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const binId = url.searchParams.get('bin');
  if (!binId) {
    ws.close(1008, 'Missing bin query parameter');
    return;
  }

  createBin(binId);
  if (!subscribers.has(binId)) subscribers.set(binId, new Set());
  subscribers.get(binId).add(ws);

  ws.on('close', () => {
    const set = subscribers.get(binId);
    if (set) {
      set.delete(ws);
      if (set.size === 0) subscribers.delete(binId);
    }
  });
});

server.listen(PORT, () => {
  console.log(`WebhookLab listening on http://0.0.0.0:${PORT}`);
});
