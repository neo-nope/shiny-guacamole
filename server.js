// server.js
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

const PACKET_SIZE = 4096;     // fixed packet size for transport
const BATCH_MS = 400;         // batching for broadcast
const EXPIRY_CHECK_MS = 5000; // clean expired messages

const app = express();
app.use(express.static(path.join(__dirname, 'public')));

// Health endpoint for uptime monitoring
app.get('/_/health', (req, res) => res.json({ status: 'ok' }));

// Simple endpoint for Uptime Robot ping
app.get('/uptime', (req, res) => res.send('OK'));

// Use dynamic port for hosting platforms
const PORT = process.env.PORT || 3000;
const server = http.createServer(app);
const wss = new WebSocket.Server({ noServer: true });

const rooms = {}; // roomId -> { clients: Set, messages: [], sendQueue: [], flushing: false }
function ensureRoom(id) {
  if (!rooms[id]) rooms[id] = { clients: new Set(), messages: [], sendQueue: [], flushing: false };
  return rooms[id];
}

server.on('upgrade', (req, socket, head) => {
  const parts = (req.url || '').split('/');
  const roomId = parts[2] || 'lobby';
  wss.handleUpgrade(req, socket, head, (ws) => {
    ws.roomId = roomId;
    wss.emit('connection', ws, req);
  });
});

wss.on('connection', (ws) => {
  const room = ensureRoom(ws.roomId);
  room.clients.add(ws);

  const now = Date.now();
  const backlog = room.messages.filter(m => m.expiry_ts > now);
  try { ws.send(JSON.stringify({ type: 'backlog', messages: backlog })); } catch(e){}

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch(e) { return; }

    if (data.type === 'join') {
      ws.alias = data.alias || `guest-${Math.floor(Math.random()*10000)}`;
      return;
    }

    if (data.type === 'msg') {
      const id = uuidv4();
      const ttl = parseInt(data.ttl) || 60;
      const expiry_ts = Date.now() + ttl*1000;
      const item = { id, ciphertext: data.ciphertext, expiry_ts, alias: ws.alias || 'guest' };

      room.messages.push(item);
      room.sendQueue.push(item);

      if (!room.flushing) {
        room.flushing = true;
        setTimeout(() => {
          // shuffle to reduce timing correlation
          for (let i = room.sendQueue.length - 1; i > 0; i--) {
            const j = Math.floor(Math.random() * (i + 1));
            [room.sendQueue[i], room.sendQueue[j]] = [room.sendQueue[j], room.sendQueue[i]];
          }
          const batch = room.sendQueue.splice(0);
          room.flushing = false;

          for (const msg of batch) {
            for (const client of room.clients) {
              if (client.readyState === WebSocket.OPEN && client.roomId === ws.roomId) {
                try { client.send(JSON.stringify({ type: 'msg', message: msg })); } catch(e){}
              }
            }
          }
        }, BATCH_MS);
      }
    }
  });

  ws.on('close', () => room.clients.delete(ws));
});

// Periodically remove expired messages
setInterval(() => {
  const now = Date.now();
  for (const roomId of Object.keys(rooms)) {
    const room = rooms[roomId];
    const before = room.messages.length;
    room.messages = room.messages.filter(m => m.expiry_ts > now);
    if (room.messages.length !== before) {
      console.log(`Room ${roomId}: expired ${before - room.messages.length} messages`);
    }
  }
}, EXPIRY_CHECK_MS);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Relay running on http://localhost:${PORT}`);
});
