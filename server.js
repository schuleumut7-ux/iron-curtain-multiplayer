const express = require('express');
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 64 * 1024 });
const rooms = new Map();
const clients = new Map();
const MODE_LIMITS = { zombie: 4, t3: 6, t5: 10 };
const VALID_MODES = Object.keys(MODE_LIMITS);
const VALID_MAPS = ['base', 'dorf', 'fabrik'];
const CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const id = () => crypto.randomUUID();
const roomLimit = (room) => MODE_LIMITS[room.mode] || MODE_LIMITS.zombie;

function code() {
  let value;
  do {
    value = Array.from({ length: 6 }, () => CHARS[crypto.randomInt(CHARS.length)]).join('');
  } while (rooms.has(value));
  return value;
}

function send(socket, data) {
  if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(data));
}

function snapshot(room) {
  return {
    code: room.code,
    hostId: room.hostId,
    mode: room.mode,
    map: room.map,
    maxPlayers: roomLimit(room),
    seed: room.seed,
    players: [...room.players.values()].map(({ id, name, team }) => ({ id, name, team }))
  };
}

const teamSize = (room, team) => [...room.players.values()].filter((p) => p.team === team).length;
const freeTeam = (room) => (teamSize(room, 'b') <= teamSize(room, 'r') ? 'b' : 'r');

// Nach einem Moduswechsel darf kein Team zu groß sein
function balanceTeams(room) {
  const half = roomLimit(room) / 2;
  for (const player of room.players.values()) {
    const other = player.team === 'b' ? 'r' : 'b';
    if (teamSize(room, player.team) > half && teamSize(room, other) < half) player.team = other;
  }
}

function broadcast(room, type) {
  const message = { type, room: snapshot(room) };
  for (const player of room.players.values()) send(player.ws, message);
}

function leave(socket) {
  const client = clients.get(socket);
  if (!client) return;
  clients.delete(socket);
  if (!client.room) return;

  const room = rooms.get(client.room);
  client.room = null;
  if (!room) return;

  room.players.delete(client.id);
  if (room.players.size === 0) {
    rooms.delete(room.code);
    return;
  }

  if (room.hostId === client.id) room.hostId = room.players.keys().next().value;
  broadcast(room, 'room:update');
}

wss.on('connection', (socket) => {
  const uid = id();
  clients.set(socket, { id: uid, room: null });
  send(socket, { type: 'hello', id: uid });

  socket.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return send(socket, { type: 'error', message: 'Ungültige Nachricht' });
    }

    const client = clients.get(socket);
    if (!client) return;

    if (data.type === 'room:create') {
      if (client.room) leave(socket);
      const roomCode = code();
      const room = {
        code: roomCode,
        hostId: uid,
        mode: 'zombie',
        map: 'base',
        started: false,
        seed: 1,
        players: new Map()
      };
      room.players.set(uid, {
        id: uid,
        name: String(data.name || 'Spieler').replace(/[<>]/g, '').slice(0, 14),
        team: 'b',
        ws: socket
      });
      rooms.set(roomCode, room);
      client.room = roomCode;
      return send(socket, { type: 'room:created', room: snapshot(room) });
    }

    if (data.type === 'room:join') {
      const room = rooms.get(String(data.code || '').toUpperCase());
      if (!room) return send(socket, { type: 'error', message: 'Raum nicht gefunden. Prüfe den Code.' });
      if (room.started) return send(socket, { type: 'error', message: 'Das Spiel läuft schon.' });
      if (room.players.size >= roomLimit(room)) {
        return send(socket, { type: 'error', message: 'Der Raum ist voll.' });
      }
      if (client.room) leave(socket);

      room.players.set(uid, {
        id: uid,
        name: String(data.name || 'Spieler').replace(/[<>]/g, '').slice(0, 14),
        team: freeTeam(room),
        ws: socket
      });
      client.room = room.code;
      broadcast(room, 'room:update');
      return send(socket, { type: 'room:joined', room: snapshot(room) });
    }

    if (data.type === 'room:leave') {
      leave(socket);
      return send(socket, { type: 'room:left' });
    }

    const room = client.room && rooms.get(client.room);
    if (!room) return send(socket, { type: 'error', message: 'Du bist in keinem Raum.' });

    if (data.type === 'game') {
      if (!room.started || !data.d) return;
      const message = { type: 'game', from: uid, d: data.d };
      for (const player of room.players.values()) {
        if (player.id !== uid && (!data.to || data.to === player.id)) send(player.ws, message);
      }
      return;
    }

    if (data.type === 'room:team') {
      const team = data.team === 'r' ? 'r' : 'b';
      const player = room.players.get(uid);
      if (room.started || player.team === team) return;
      if (teamSize(room, team) >= roomLimit(room) / 2) {
        return send(socket, { type: 'error', message: 'Dieses Team ist voll.' });
      }
      player.team = team;
      return broadcast(room, 'room:update');
    }

    if (data.type === 'room:settings') {
      if (room.hostId !== uid) return send(socket, { type: 'error', message: 'Nur der Gastgeber kann Einstellungen ändern.' });
      const nextMode = VALID_MODES.includes(data.mode) ? data.mode : room.mode;
      const nextMap = VALID_MAPS.includes(data.map) ? data.map : room.map;
      if (room.players.size > MODE_LIMITS[nextMode]) {
        return send(socket, { type: 'error', message: 'Für diesen Modus sind bereits zu viele Spieler im Raum.' });
      }
      room.mode = nextMode;
      room.map = nextMap;
      balanceTeams(room);
      return broadcast(room, 'room:update');
    }

    if (data.type === 'room:start') {
      if (room.hostId !== uid) return send(socket, { type: 'error', message: 'Nur der Gastgeber kann starten.' });
      if (room.started) return;
      room.started = true;
      room.seed = crypto.randomInt(1, 2 ** 31);
      broadcast(room, 'room:started');
    }
  });

  socket.on('close', () => leave(socket));
  socket.on('error', () => leave(socket));
});

app.get('/health', (_request, response) => {
  response.json({
    ok: true,
    service: 'iron-curtain-multiplayer',
    rooms: rooms.size,
    connections: clients.size
  });
});

app.use(express.static(__dirname));
app.get('*', (_request, response) => response.sendFile(path.join(__dirname, 'index.html')));

server.listen(process.env.PORT || 3000, '0.0.0.0', () => {
  console.log('Iron Curtain multiplayer server online');
});
