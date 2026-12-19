const http = require('http');
const path = require('path');
const express = require('express');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ROOM_TTL_MS = 6 * 60 * 60 * 1000; // 6 hours

const app = express();
app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', rooms: rooms.size });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 15 * 1024 * 1024 });

// In-memory room store: roomCode -> { state, clients: Set<ws>, updatedAt }
const rooms = new Map();

function getOrCreateRoom(roomCode) {
  let room = rooms.get(roomCode);
  if (!room) {
    room = { state: null, clients: new Set(), updatedAt: Date.now() };
    rooms.set(roomCode, room);
  }
  room.updatedAt = Date.now();
  return room;
}

function broadcastPresence(room) {
  let teachers = 0;
  let students = 0;
  for (const client of room.clients) {
    if (client.readyState === 1) {
      if (client.role === 'teacher') teachers++;
      else students++;
    }
  }
  const msg = JSON.stringify({ type: 'PRESENCE', teachers, students });
  for (const client of room.clients) {
    if (client.readyState === 1) client.send(msg);
  }
}

wss.on('connection', (ws) => {
  ws.roomCode = null;
  ws.role = 'student';
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (data.type === 'JOIN' && typeof data.roomCode === 'string') {
      const code = data.roomCode.trim().toUpperCase().slice(0, 32);
      if (!code) return;

      // Leave previous room if any
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        const prev = rooms.get(ws.roomCode);
        prev.clients.delete(ws);
        broadcastPresence(prev);
      }

      ws.roomCode = code;
      ws.role = data.role === 'teacher' ? 'teacher' : 'student';
      const room = getOrCreateRoom(code);
      room.clients.add(ws);

      if (room.state) {
        ws.send(JSON.stringify({ type: 'SYNC_STATE', payload: room.state }));
      } else if (ws.role === 'teacher' && data.initialState) {
        room.state = data.initialState;
      }

      broadcastPresence(room);
      return;
    }

    if (!ws.roomCode || !rooms.has(ws.roomCode)) return;
    const room = rooms.get(ws.roomCode);
    room.updatedAt = Date.now();

    if (data.type === 'SYNC_STATE' && data.payload) {
      // Enforce teacher's lock on the server side
      if (ws.role === 'student' && room.state && room.state.studentCanDraw === false) {
        return;
      }
      room.state = data.payload;
      const out = JSON.stringify({ type: 'SYNC_STATE', payload: room.state });
      for (const client of room.clients) {
        if (client !== ws && client.readyState === 1) {
          client.send(out);
        }
      }
      return;
    }

    if (data.type === 'LASER' && typeof data.x === 'number' && typeof data.y === 'number') {
      const out = JSON.stringify({ type: 'LASER', x: data.x, y: data.y });
      for (const client of room.clients) {
        if (client !== ws && client.readyState === 1) {
          client.send(out);
        }
      }
    }
  });

  ws.on('close', () => {
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      const room = rooms.get(ws.roomCode);
      room.clients.delete(ws);
      broadcastPresence(room);
    }
  });
});

// Keep-alive ping & stale room cleanup
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (room.clients.size === 0 && now - room.updatedAt > ROOM_TTL_MS) {
      rooms.delete(code);
    }
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`КлассДоска запущена: http://localhost:${PORT}`);
});
