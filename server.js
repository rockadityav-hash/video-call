// Serves index.html and relays WebRTC signaling. Video and audio go peer to peer.
// Meetings are created by a host, get a random unguessable id, and guests wait for approval.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PEERS = 8;
const ice = [{ urls: 'stun:stun.l.google.com:19302' }];
if (process.env.TURN_URL) {
  ice.push({ urls: process.env.TURN_URL, username: process.env.TURN_USER, credential: process.env.TURN_PASS });
}

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});

const rooms = new Map(); // meeting id -> { host, peers: Map(id -> ws), waiting: Map(id -> ws) }
const send = (ws, msg) => ws && ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));
const cleanName = n => String(n || 'Guest').trim().slice(0, 30) || 'Guest';

function admit(room, id, ws) {
  send(ws, { type: 'welcome', ice, peers: [...room.peers].map(([pid, p]) => ({ id: pid, name: p.name })) });
  room.peers.forEach(p => send(p, { type: 'joined', id, name: ws.name }));
  room.peers.set(id, ws);
}

new WebSocketServer({ server, maxPayload: 256 * 1024 }).on('connection', ws => {
  const id = crypto.randomUUID();
  let key = null, room = null;
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;

    if (m.type === 'create' && !room) {
      key = crypto.randomBytes(12).toString('base64url'); // 96 bits: not guessable
      room = { host: id, peers: new Map([[id, ws]]), waiting: new Map() };
      ws.name = cleanName(m.name);
      rooms.set(key, room);
      send(ws, { type: 'created', room: key, ice });
    } else if (m.type === 'join' && !room) {
      const target = rooms.get(String(m.room || ''));
      if (!target) return send(ws, { type: 'notfound' });
      if (target.peers.size + target.waiting.size >= MAX_PEERS + 10) return send(ws, { type: 'full' });
      key = String(m.room);
      room = target;
      ws.name = cleanName(m.name);
      room.waiting.set(id, ws);
      send(ws, { type: 'waiting' });
      send(room.peers.get(room.host), { type: 'request', id, name: ws.name });
    } else if (room && room.host === id && (m.type === 'admit' || m.type === 'deny')) {
      const guest = room.waiting.get(m.id);
      if (!guest) return;
      room.waiting.delete(m.id);
      if (m.type === 'deny') return send(guest, { type: 'denied' });
      if (room.peers.size >= MAX_PEERS) return send(guest, { type: 'full' });
      admit(room, m.id, guest);
    } else if (room && room.peers.has(id) && m.type === 'signal') {
      send(room.peers.get(m.to), { type: 'signal', from: id, data: m.data });
    } else if (room && room.peers.has(id) && m.type === 'booth') {
      room.peers.forEach((p, pid) => pid !== id && send(p, { type: 'booth' }));
    } else if (room && room.peers.has(id) && m.type === 'chat') {
      const text = String(m.text || '').slice(0, 500);
      if (text) room.peers.forEach((p, pid) => pid !== id && send(p, { type: 'chat', from: id, name: ws.name, text }));
    } else if (room && room.peers.has(id) && m.type === 'state') {
      room.peers.forEach((p, pid) => pid !== id &&
        send(p, { type: 'state', from: id, sharing: !!m.sharing, cam: !!m.cam, mic: !!m.mic }));
    }
  });

  ws.on('close', () => {
    if (!room) return;
    if (room.waiting.delete(id)) send(room.peers.get(room.host), { type: 'cancel', id });
    if (room.peers.delete(id)) {
      room.peers.forEach(p => send(p, { type: 'left', id }));
      if (room.host === id && room.peers.size) { // pass hosting to the next person
        room.host = room.peers.keys().next().value;
        const newHost = room.peers.get(room.host);
        send(newHost, { type: 'host' });
        room.waiting.forEach((g, gid) => send(newHost, { type: 'request', id: gid, name: g.name }));
      }
    }
    if (!room.peers.size) {
      room.waiting.forEach(g => send(g, { type: 'ended' }));
      rooms.delete(key);
    }
  });
});

// Drop connections that stopped answering
setInterval(() => rooms.forEach(r => [...r.peers.values(), ...r.waiting.values()].forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
})), 30000);

server.listen(PORT, () => console.log(`Huddle running at http://localhost:${PORT}`));
