const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const multer = require('multer');
const { WebSocketServer } = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const UP = path.join(__dirname, 'uploads');
if (!fs.existsSync(UP)) fs.mkdirSync(UP);
const upload = multer({ dest: UP, limits: { fileSize: 60 * 1024 * 1024 } });

const rooms = {};

function code() {
  let c;
  do { c = String(Math.floor(1000 + Math.random() * 9000)); } while (rooms[c]);
  return c;
}

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function broadcast(room, obj) {
  room.clients.forEach(c => send(c, obj));
}

app.use(express.static(__dirname));
app.use('/uploads', express.static(UP));

app.post('/upload/:room', upload.single('song'), (req, res) => {
  const room = rooms[req.params.room];
  if (!room || !req.file) return res.status(400).json({ error: 'bad' });
  const song = {
    id: req.file.filename,
    name: Buffer.from(req.file.originalname, 'latin1').toString('utf8'),
    url: '/uploads/' + req.file.filename
  };
  room.songs.push(song);
  broadcast(room, { type: 'songs', songs: room.songs });
  res.json({ ok: true });
});

wss.on('connection', ws => {
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }

    if (m.type === 'ping') {
      return send(ws, { type: 'pong', t0: m.t0, ts: Date.now() });
    }

    if (m.type === 'create') {
      const c = code();
      rooms[c] = { host: ws, clients: new Set([ws]), songs: [], state: null };
      ws.room = c; ws.isHost = true;
      return send(ws, { type: 'created', code: c });
    }

    if (m.type === 'join') {
      const room = rooms[m.code];
      if (!room) return send(ws, { type: 'error', msg: 'कोड गलत है' });
      room.clients.add(ws); ws.room = m.code; ws.isHost = false;
      send(ws, { type: 'joined', code: m.code });
      send(ws, { type: 'songs', songs: room.songs });
      if (room.state) send(ws, { type: 'state', state: room.state });
      return broadcast(room, { type: 'count', n: room.clients.size });
    }

    const room = rooms[ws.room];
    if (!room || !ws.isHost) return;

    if (m.type === 'state') {
      room.state = m.state;
      broadcast(room, { type: 'state', state: m.state });
    }
  });

  ws.on('close', () => {
    const room = rooms[ws.room];
    if (!room) return;
    room.clients.delete(ws);
    if (ws.isHost) {
      broadcast(room, { type: 'ended' });
      room.songs.forEach(s => fs.unlink(path.join(UP, s.id), () => {}));
      delete rooms[ws.room];
    } else {
      broadcast(room, { type: 'count', n: room.clients.size });
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('chal raha hai ' + PORT));
