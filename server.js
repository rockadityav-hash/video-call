// Serves index.html and relays WebRTC signaling. Video and audio go peer to peer.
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

const rooms = new Map(); // room name -> Map(id -> socket)
const send = (ws, msg) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));

new WebSocketServer({ server, maxPayload: 256 * 1024 }).on('connection', ws => {
  const id = crypto.randomUUID();
  let room = null;
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;

    if (m.type === 'join' && !room) {
      const key = String(m.room || '').trim().slice(0, 40);
      if (!key) return;
      const peers = rooms.get(key) || new Map();
      if (peers.size >= MAX_PEERS) return send(ws, { type: 'full' });
      rooms.set(key, peers);
      room = key;
      ws.name = String(m.name || 'Guest').slice(0, 30);
      send(ws, { type: 'welcome', ice, peers: [...peers].map(([pid, p]) => ({ id: pid, name: p.name })) });
      peers.forEach(p => send(p, { type: 'joined', id, name: ws.name }));
      peers.set(id, ws);
    } else if (room && m.type === 'signal') {
      const target = rooms.get(room).get(m.to);
      if (target) send(target, { type: 'signal', from: id, data: m.data });
    } else if (room && m.type === 'state') {
      rooms.get(room).forEach((p, pid) => pid !== id && send(p, { type: 'state', from: id, sharing: !!m.sharing }));
    }
  });

  ws.on('close', () => {
    const peers = rooms.get(room);
    if (!peers) return;
    peers.delete(id);
    peers.forEach(p => send(p, { type: 'left', id }));
    if (!peers.size) rooms.delete(room);
  });
});

// Drop connections that stopped answering
setInterval(() => rooms.forEach(peers => peers.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
})), 30000);

server.listen(PORT, () => console.log(`Huddle running at http://localhost:${PORT}`));
