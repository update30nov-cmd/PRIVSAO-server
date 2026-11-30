'use strict';
/**
 * BATTLE PRIVS — servidor online em tempo real
 * - Serve o index.html (com gzip) e aceita WebSocket na MESMA porta/URL.
 * - Matchmaking por modo, salas, relay de posição/tiros/dano, migração de host.
 *
 * Modos (iguais ao jogo): 0 Royale · 1 Competitivo · 2 Leve (12) · 3 Só Players · 4 1x1
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const LOBBY_SECONDS = 15;       // espera da sala antes de começar
const DUEL_START_SECONDS = 3;   // 1x1: começa 3s depois de achar o rival
const FULL_START_SECONDS = 2;   // sala cheia: começa em 2s
const MAX_PER_IP = 20;          // conexões simultâneas por IP (redes móveis têm NAT)
const MAX_PAYLOAD = 32 * 1024;

const capOf = m => (m === 2 ? 12 : m === 4 ? 2 : 30);
const minOf = m => (m === 3 || m === 4 ? 2 : 1);

/* ---------------------------- HTTP (index.html) ---------------------------- */
function loadHtml() {
  for (const name of ['index.html', 'Index.html']) {
    const f = path.join(__dirname, name);
    if (fs.existsSync(f)) {
      const raw = fs.readFileSync(f);
      return { raw, gz: zlib.gzipSync(raw, { level: 9 }) };
    }
  }
  const raw = Buffer.from('<h1>index.html nao encontrado</h1>');
  return { raw, gz: zlib.gzipSync(raw) };
}
const HTML = loadHtml();

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405); return res.end();
  }
  if (url === '/health' || url === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({
      ok: true, players: players.size, rooms: rooms.size, queues: queues.size,
      uptime: Math.round(process.uptime())
    }));
  }
  if (url === '/' || url === '/index.html') {
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const body = gz ? HTML.gz : HTML.raw;
    const h = {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-cache',
      'Content-Length': body.length,
      'X-Content-Type-Options': 'nosniff'
    };
    if (gz) h['Content-Encoding'] = 'gzip';
    h['Vary'] = 'Accept-Encoding';
    res.writeHead(200, h);
    return res.end(req.method === 'HEAD' ? undefined : body);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('404');
});

/* ------------------------------- Estado ----------------------------------- */
const players = new Map();  // id -> player
const queues = new Map();   // key(modo|duo) -> fila aberta
const rooms = new Map();    // id -> sala em jogo
const ipCount = new Map();
let nextPlayer = 1, nextRoom = 1;

const num = v => typeof v === 'number' && Number.isFinite(v);
const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const cleanName = n =>
  String(n == null ? '' : n).replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 12) || 'Jogador';

function send(p, obj) {
  const ws = p.ws;
  if (ws.readyState !== 1) return;
  try { ws.send(JSON.stringify(obj)); } catch (e) {}
}
function relay(room, from, obj) {
  const s = JSON.stringify(obj);
  for (const o of room.players.values()) {
    if (o === from || o.ws.readyState !== 1) continue;
    if (o.ws.bufferedAmount > 1e6) continue; // cliente lento: descarta
    try { o.ws.send(s); } catch (e) {}
  }
}

/* ------------------------------ Matchmaking ------------------------------- */
function joinQueue(p) {
  const key = p.m + '|' + p.dq;
  let q = queues.get(key);
  if (!q) {
    q = { key, m: p.m, dq: p.dq, players: [], deadline: Date.now() + LOBBY_SECONDS * 1000, timer: null };
    queues.set(key, q);
    q.timer = setInterval(() => tickQueue(q), 1000);
  }
  q.players.push(p);
  p.queue = q;
  schedule(q);
  broadcastLobby(q);
}

function leftOf(q) {
  if (q.deadline == null) return LOBBY_SECONDS;
  return Math.max(0, Math.ceil((q.deadline - Date.now()) / 1000));
}
function broadcastLobby(q) {
  const msg = { t: 'lobby', left: leftOf(q), n: q.players.length };
  for (const p of q.players) send(p, msg);
}
function schedule(q) {
  const n = q.players.length, now = Date.now();
  if (q.m === 4) {                       // 1x1: só começa com 2 jogadores
    if (n >= 2) { if (q.deadline == null) q.deadline = now + DUEL_START_SECONDS * 1000; }
    else q.deadline = null;
  } else if (n >= capOf(q.m)) {          // sala cheia: começa logo
    q.deadline = Math.min(q.deadline == null ? Infinity : q.deadline, now + FULL_START_SECONDS * 1000);
  }
}
function closeQueue(q) {
  clearInterval(q.timer);
  if (queues.get(q.key) === q) queues.delete(q.key);
}
function tickQueue(q) {
  const n = q.players.length;
  if (!n) return closeQueue(q);
  if (q.deadline == null) return broadcastLobby(q);
  if (leftOf(q) <= 0) {
    if (n < minOf(q.m)) {                // faltam jogadores: reinicia a espera
      q.deadline = q.m === 4 ? null : Date.now() + LOBBY_SECONDS * 1000;
      return broadcastLobby(q);
    }
    return startMatch(q);
  }
  broadcastLobby(q);
}

function startMatch(q) {
  closeQueue(q);
  const list = q.players.filter(p => p.ws.readyState === 1);
  const room = { id: 'r' + nextRoom++, m: q.m, dq: q.dq, players: new Map(), host: list[0].id };
  for (const p of list) { p.queue = null; p.room = room; p.dead = false; room.players.set(p.id, p); }
  rooms.set(room.id, room);
  const msg = {
    t: 'start',
    seed: (Math.random() * 1e9) | 0,
    c: q.m === 1 ? 1 : 0,
    du: q.m === 4 ? 1 : 0,
    dq: q.dq,
    host: room.host,
    ps: list.map(p => ({ id: p.id, n: p.name, skin: p.skin }))
  };
  for (const p of list) send(p, msg);
  console.log(`[sala ${room.id}] modo=${q.m} duo=${q.dq} jogadores=${list.length}`);
}

function removeFromQueue(p) {
  const q = p.queue;
  if (!q) return;
  p.queue = null;
  q.players = q.players.filter(x => x !== p);
  if (!q.players.length) return closeQueue(q);
  schedule(q);
  broadcastLobby(q);
}

function removeFromRoom(p) {
  const r = p.room;
  if (!r) return;
  p.room = null;
  r.players.delete(p.id);
  if (!r.players.size) { rooms.delete(r.id); return; }
  const left = { t: 'left', id: p.id };
  for (const o of r.players.values()) send(o, left);
  if (r.host === p.id) {                 // migra o host (quem simula os bots)
    const all = [...r.players.values()];
    const nh = all.find(o => !o.dead) || all[0];
    r.host = nh.id;
    const hm = { t: 'host', id: nh.id };
    for (const o of r.players.values()) send(o, hm);
  }
}

/* ------------------------------ Mensagens --------------------------------- */
function onMessage(p, raw) {
  // limite de taxa (token bucket)
  const now = Date.now();
  p.tokens = Math.min(400, p.tokens + (now - p.tLast) * 0.2); // 200 msg/s
  p.tLast = now;
  if (p.tokens < 1) return;
  p.tokens -= 1;

  let m;
  try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;

  switch (m.t) {
    case 'join': {
      removeFromRoom(p); removeFromQueue(p);
      const mode = Number.isInteger(m.m) && m.m >= 0 && m.m <= 4 ? m.m : 0;
      p.m = mode;
      p.dq = m.dq && mode < 3 ? 1 : 0;
      p.name = cleanName(m.n);
      p.skin = Number.isInteger(m.skin) ? clamp(m.skin, 0, 63) : 0;
      p.dead = false;
      joinQueue(p);
      break;
    }
    case 'leave':
      removeFromQueue(p); removeFromRoom(p);
      break;
  }

  const room = p.room;
  if (!room) return;

  switch (m.t) {
    case 'p': // posição do jogador
      if (!num(m.x) || !num(m.y) || !num(m.z)) return;
      relay(room, p, {
        t: 'p', id: p.id,
        x: clamp(m.x, -3000, 3000), y: clamp(m.y, -500, 3000), z: clamp(m.z, -3000, 3000),
        yaw: num(m.yaw) ? m.yaw : 0, w: m.w | 0, n: m.n ? 1 : 0, c: m.c ? 1 : 0
      });
      break;
    case 'f': { // tiro (rastro visual)
      const v3 = a => Array.isArray(a) && a.length === 3 && a.every(num);
      if (!v3(m.a) || !v3(m.b)) return;
      relay(room, p, { t: 'f', a: m.a, b: m.b, w: num(m.w) ? m.w : -1 });
      break;
    }
    case 'dmg': { // dano jogador → jogador
      const to = room.players.get(String(m.to));
      if (!to || to === p || !num(m.d)) return;
      send(to, { t: 'dmg', from: p.id, d: clamp(m.d, 0, 100), bot: m.bot ? 1 : 0 });
      break;
    }
    case 'hit': { // dano em bot → vai só para o host (ele simula os bots)
      const host = room.players.get(room.host);
      if (!host || host === p || !num(m.i) || !num(m.d)) return;
      send(host, { t: 'hit', i: m.i | 0, d: clamp(m.d, 0, 100), from: p.id });
      break;
    }
    case 'd': { // jogador morreu
      p.dead = true;
      const by = typeof m.by === 'string' && room.players.has(m.by) ? m.by : 0;
      relay(room, p, { t: 'd', id: p.id, by });
      break;
    }
    case 'pk': // item coletado
      if (!num(m.i)) return;
      relay(room, p, { t: 'pk', i: m.i | 0 });
      break;
    case 'b': { // estado dos bots (só o host envia)
      if (room.host !== p.id || !Array.isArray(m.a)) return;
      const a = m.a.slice(0, 40).filter(x => Array.isArray(x) && x.length >= 7 && x.every(num));
      relay(room, p, { t: 'b', a });
      break;
    }
  }
}

/* ------------------------------ WebSocket --------------------------------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const c = (ipCount.get(ip) || 0) + 1;
  if (c > MAX_PER_IP) { ws.close(1013, 'muitas conexoes'); return; }
  ipCount.set(ip, c);
  try { req.socket.setNoDelay(true); } catch (e) {}

  const p = {
    id: 'p' + nextPlayer++, ws, ip, name: 'Jogador', skin: 0, m: 0, dq: 0,
    queue: null, room: null, dead: false, tokens: 400, tLast: Date.now()
  };
  players.set(p.id, p);
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  send(p, { t: 'hi', id: p.id });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    try { onMessage(p, data.toString()); } catch (e) { console.error('erro msg:', e.message); }
  });
  ws.on('close', () => {
    removeFromQueue(p); removeFromRoom(p);
    players.delete(p.id);
    const n = (ipCount.get(ip) || 1) - 1;
    n <= 0 ? ipCount.delete(ip) : ipCount.set(ip, n);
  });
  ws.on('error', () => {});
});

// heartbeat: mantém a conexão viva no Render e derruba conexões mortas
const hb = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 25000);

server.listen(PORT, '0.0.0.0', () => console.log(`BATTLE PRIVS online na porta ${PORT}`));

function shutdown() {
  clearInterval(hb);
  for (const ws of wss.clients) ws.close(1001);
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
