// Taiman multiplayer serveri. Tashqi kutubxona kerak emas (faqat Node.js 18+).
//   node server.js            -> 8080 port (PORT muhit o'zgaruvchisi bilan o'zgartiriladi)
// Protokol: WebSocket, matnli JSON xabarlar. Xona = kod (3..12 harf/raqam), xonada 4 tagacha o'yinchi.
//   mijoz -> server: {t:"join",room,name,char} | {t:"state",f:[9],i:[7]} | {t:"hit",to,dmg} | {t:"chat",text}
//   server -> mijoz: {t:"welcome",id,players:[{id,name,char}]} | {t:"joined",id,name,char} | {t:"left",id}
//                    {t:"state",id,f,i} | {t:"hit",from,dmg} | {t:"chat",from,name,text} | {t:"error",msg}
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_PLAYERS = 4;
const MAX_PAYLOAD = 4096;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const rooms = new Map();   // kod -> { players: Map(id -> Client) }

class Client {
  constructor(socket) {
    this.socket = socket; this.buf = Buffer.alloc(0);
    this.room = null; this.id = -1; this.name = ''; this.char = '';
    this.alive = true; this.lastMsg = Date.now(); this.lastState = 0; this.lastHit = 0; this.lastChat = 0;
    this.frag = null; this.voiceSec = 0; this.voiceCnt = 0;
  }
  send(obj) { this.sendFrame(0x1, Buffer.from(JSON.stringify(obj))); }
  sendFrame(op, payload) {
    if (this.socket.destroyed) return;
    let head;
    if (payload.length < 126) head = Buffer.from([0x80 | op, payload.length]);
    else if (payload.length < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(payload.length, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(payload.length), 2); }
    this.socket.write(Buffer.concat([head, payload]));
  }
  close(code = 1000) { const b = Buffer.alloc(2); b.writeUInt16BE(code); try { this.sendFrame(0x8, b); } catch (e) {} this.socket.end(); }
}

function broadcast(room, obj, except) {
  for (const c of room.players.values()) if (c !== except) c.send(obj);
}

function cleanName(s) { return String(s || 'Oyinchi').replace(/[^\p{L}\p{N} _.-]/gu, '').slice(0, 16) || 'Oyinchi'; }

function onMessage(c, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  const now = Date.now();
  if (m.t === 'join') {
    if (c.room) return;
    const code = String(m.room || '').toUpperCase();
    if (!/^[A-Z0-9]{3,12}$/.test(code)) return c.send({ t: 'error', msg: 'Xona kodi 3-12 ta harf/raqam bo\'lsin' });
    let room = rooms.get(code);
    if (!room) { room = { code, players: new Map() }; rooms.set(code, room); }
    let id = -1;
    for (let i = 0; i < MAX_PLAYERS; i++) if (!room.players.has(i)) { id = i; break; }
    if (id < 0) return c.send({ t: 'error', msg: 'Xona to\'la (4 ta o\'yinchi)' });
    c.room = room; c.id = id; c.name = cleanName(m.name); c.char = String(m.char || '').slice(0, 16);
    const players = [...room.players.values()].map(p => ({ id: p.id, name: p.name, char: p.char }));
    room.players.set(id, c);
    c.send({ t: 'welcome', id, room: code, players });
    broadcast(room, { t: 'joined', id, name: c.name, char: c.char }, c);
    log(`+ ${c.name} (#${id}) xona ${code} [${room.players.size}]`);
    return;
  }
  if (!c.room) return;
  if (m.t === 'state') {
    if (now - c.lastState < 30) return;                       // ~33 Hz dan tez emas
    c.lastState = now;
    if (!Array.isArray(m.f) || !Array.isArray(m.i) || m.f.length !== 9 || m.i.length !== 7) return;
    if (!m.f.every(Number.isFinite) || !m.i.every(Number.isInteger)) return;
    broadcast(c.room, { t: 'state', id: c.id, f: m.f, i: m.i }, c);
  } else if (m.t === 'hit') {
    if (now - c.lastHit < 120) return;                         // zarba tezligi cheklovi
    const to = c.room.players.get(m.to);
    const dmg = Math.max(1, Math.min(100, m.dmg | 0));
    if (!to || to === c || !(m.dmg > 0)) return;
    c.lastHit = now;
    to.send({ t: 'hit', from: c.id, dmg });
  } else if (m.t === 'chat') {
    if (now - c.lastChat < 400) return;
    c.lastChat = now;
    const text = String(m.text || '').replace(/[\r\n]+/g, ' ').trim().slice(0, 120);
    if (text) broadcast(c.room, { t: 'chat', from: c.id, name: c.name, text }, null);
  }
}

// Ovoz: mijoz binary kadr yuboradi (u-law 8 kHz). Biz oldiga yuboruvchi id sini qo'shib, xonadagi boshqalarga uzatamiz.
function onBinary(c, buf) {
  if (!c.room || buf.length === 0 || buf.length > 1024) return;
  const sec = Math.floor(Date.now() / 1000);
  if (sec !== c.voiceSec) { c.voiceSec = sec; c.voiceCnt = 0; }
  if (++c.voiceCnt > 60) return;                              // sekundiga 60 ta kadrdan ko'p emas
  const out = Buffer.concat([Buffer.from([c.id]), buf]);
  for (const p of c.room.players.values()) if (p !== c) p.sendFrame(0x2, out);
}

function onClose(c) {
  if (!c.alive) return;
  c.alive = false;
  if (c.room) {
    c.room.players.delete(c.id);
    broadcast(c.room, { t: 'left', id: c.id });
    log(`- ${c.name} (#${c.id}) xona ${c.room.code} [${c.room.players.size}]`);
    if (c.room.players.size === 0) rooms.delete(c.room.code);
  }
}

function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  c.lastMsg = Date.now();
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; const big = b.readBigUInt64BE(2); if (big > BigInt(MAX_PAYLOAD)) return c.close(1009); len = Number(big); off = 10; }
    if (len > MAX_PAYLOAD) return c.close(1009);
    if (!masked) return c.close(1002);                          // mijoz xabarlari doim maskalangan
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const data = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 0x8) return c.close();
    if (op === 0x9) { c.sendFrame(0xA, data); continue; }
    if (op === 0xA) continue;
    if (op === 0x1 || op === 0x2) c.frag = { op, parts: [data] };
    else if (op === 0x0 && c.frag) c.frag.parts.push(data);
    else continue;
    if (fin) {
      const full = Buffer.concat(c.frag.parts), fop = c.frag.op; c.frag = null;
      if (full.length <= MAX_PAYLOAD) { if (fop === 0x2) onBinary(c, full); else onMessage(c, full.toString('utf8')); }
    }
  }
}

function log(s) { console.log(new Date().toISOString().slice(11, 19), s); }

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok rooms=' + rooms.size); }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Taiman multiplayer serveri ishlayapti.\n');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  log('upgrade host=' + req.headers.host + ' ip=' + (req.headers['x-forwarded-for'] || socket.remoteAddress));
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = new Client(socket);
  socket.on('data', d => { try { onData(c, d); } catch (e) { socket.destroy(); } });
  socket.on('close', () => onClose(c));
  socket.on('error', () => socket.destroy());
});

// 30 soniya jim turgan ulanishlar yopiladi (mijoz har 10 soniyada ping yuboradi)
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) for (const c of room.players.values()) if (now - c.lastMsg > 30000) c.socket.destroy();
}, 5000);

server.listen(PORT, '0.0.0.0', () => log('Taiman serveri :' + PORT));

// Railway qayta ishga tushirganda SIGTERM yuboradi: ulanishlarni yopib, xatosiz chiqamiz (npm error chiqmaydi).
function shutdown() {
  log('SIGTERM: yopilmoqda');
  for (const room of rooms.values()) for (const c of room.players.values()) { try { c.close(1001); } catch (e) {} }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
