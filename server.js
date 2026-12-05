'use strict';
// Relay em memoria: guarda o ultimo estado de cada cliente por sala e devolve o estado dos outros.
// Nada vai para disco. Reiniciar o processo apaga todas as salas.
const http = require('http');

const PORT = Number(process.env.PORT) || 8787;
const MAX_BODY = Number(process.env.MAX_BODY) || 400000;      // bytes por requisicao
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 500;
const MAX_PEERS = Number(process.env.MAX_PEERS) || 8;          // clientes que enviam, por sala
const PEER_TTL_MS = Number(process.env.PEER_TTL_MS) || 25000;  // sem poll por esse tempo = saiu
const RATE_PER_SEC = Number(process.env.RATE_PER_SEC) || 20;   // requisicoes/s por IP
const TRUST_PROXY = process.env.TRUST_PROXY === '1';           // usar X-Forwarded-For (atras de proxy)

const ROOM_RE = /^[A-Za-z0-9_-]{6,32}$/;
const CLIENT_RE = /^[A-Za-z0-9]{8,32}$/;

const rooms = new Map(); // room -> Map(clientId -> { name, userId, rev, data, seen })

function send(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function readJson(req, res, cb) {
  let size = 0;
  const chunks = [];
  let aborted = false;
  req.on('data', (c) => {
    if (aborted) return;
    size += c.length;
    if (size > MAX_BODY) {
      aborted = true;
      send(res, 413, { error: 'payload grande demais (limite ' + MAX_BODY + ' bytes)' });
      req.destroy();
      return;
    }
    chunks.push(c);
  });
  req.on('end', () => {
    if (aborted) return;
    let parsed;
    try {
      parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch (e) {
      return send(res, 400, { error: 'JSON invalido' });
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return send(res, 400, { error: 'corpo precisa ser um objeto JSON' });
    }
    cb(parsed);
  });
  req.on('error', () => {});
}

// limitador simples de janela fixa de 1s por IP
const hits = new Map();
function limited(req) {
  let ip = req.socket.remoteAddress || '?';
  if (TRUST_PROXY) {
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string' && xff.length > 0) ip = xff.split(',')[0].trim();
  }
  const sec = Math.floor(Date.now() / 1000);
  const h = hits.get(ip);
  if (!h || h.sec !== sec) {
    hits.set(ip, { sec, n: 1 });
    return false;
  }
  h.n += 1;
  return h.n > RATE_PER_SEC;
}

function pruneRoom(room) {
  const peers = rooms.get(room);
  if (!peers) return;
  const now = Date.now();
  for (const [id, p] of peers) {
    if (now - p.seen > PEER_TTL_MS) peers.delete(id);
  }
  if (peers.size === 0) rooms.delete(room);
}

setInterval(() => {
  for (const room of Array.from(rooms.keys())) pruneRoom(room);
  const sec = Math.floor(Date.now() / 1000);
  for (const [ip, h] of hits) if (h.sec < sec - 5) hits.delete(ip);
}, 10000).unref();

function handlePush(room, body, res) {
  const c = body.c;
  if (typeof c !== 'string' || !CLIENT_RE.test(c)) return send(res, 400, { error: 'client id invalido' });
  if (typeof body.name !== 'string' || body.name.length < 1 || body.name.length > 40) {
    return send(res, 400, { error: 'name invalido' });
  }
  if (typeof body.userId !== 'number' || !Number.isFinite(body.userId)) {
    return send(res, 400, { error: 'userId invalido' });
  }
  const data = body.data;
  if (data === null || typeof data !== 'object' || Array.isArray(data) || data.__t !== 'T') {
    return send(res, 400, { error: 'data invalido' });
  }
  pruneRoom(room);
  let peers = rooms.get(room);
  if (!peers) {
    if (rooms.size >= MAX_ROOMS) return send(res, 503, { error: 'servidor cheio' });
    peers = new Map();
    rooms.set(room, peers);
  }
  const existing = peers.get(c);
  if (!existing && peers.size >= MAX_PEERS) return send(res, 403, { error: 'sala cheia' });
  const rev = (existing ? existing.rev : 0) + 1;
  peers.set(c, { name: body.name, userId: body.userId, rev, data, seen: Date.now() });
  return send(res, 200, { ok: true, rev });
}

function handlePull(room, url, res) {
  const c = url.searchParams.get('c') || '';
  if (!CLIENT_RE.test(c)) return send(res, 400, { error: 'client id invalido' });
  const noData = url.searchParams.get('nodata') === '1';
  const known = new Map();
  const knownRaw = url.searchParams.get('known') || '';
  if (knownRaw.length <= 2000) {
    for (const part of knownRaw.split(',')) {
      const i = part.lastIndexOf(':');
      if (i > 0) known.set(part.slice(0, i), Number(part.slice(i + 1)));
    }
  }
  pruneRoom(room);
  const peers = rooms.get(room);
  const out = [];
  let registered = false;
  if (peers) {
    const me = peers.get(c);
    if (me) {
      me.seen = Date.now(); // quem envia tambem mantem presenca pelo poll
      registered = true;
    }
    for (const [id, p] of peers) {
      if (id === c) continue;
      const item = { c: id, name: p.name, userId: p.userId, rev: p.rev };
      if (!noData && known.get(id) !== p.rev) item.data = p.data;
      out.push(item);
    }
  }
  return send(res, 200, { peers: out, registered });
}

function handleLeave(room, body, res) {
  const c = body.c;
  if (typeof c === 'string' && CLIENT_RE.test(c)) {
    const peers = rooms.get(room);
    if (peers) {
      peers.delete(c);
      if (peers.size === 0) rooms.delete(room);
    }
  }
  return send(res, 200, { ok: true });
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, 'http://localhost');
  } catch (e) {
    return send(res, 400, { error: 'url invalida' });
  }
  if (req.method === 'GET' && url.pathname === '/health') return send(res, 200, { ok: true });
  if (limited(req)) return send(res, 429, { error: 'muitas requisicoes' });

  const m = url.pathname.match(/^\/r\/([^/]+)(?:\/(push|leave))?$/);
  if (!m || !ROOM_RE.test(m[1])) return send(res, 404, { error: 'rota invalida' });
  const room = m[1];
  const action = m[2];

  if (req.method === 'GET' && !action) return handlePull(room, url, res);
  if (req.method === 'POST' && action === 'push') return readJson(req, res, (b) => handlePush(room, b, res));
  if (req.method === 'POST' && action === 'leave') return readJson(req, res, (b) => handleLeave(room, b, res));
  return send(res, 405, { error: 'metodo nao permitido' });
});

server.listen(PORT, () => {
  console.log('relay ouvindo na porta ' + PORT);
});
