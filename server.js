const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const multer = require('multer');
const { WebSocketServer } = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const UP = path.join(__dirname, 'uploads');
if (!fs.existsSync(UP)) fs.mkdirSync(UP);
const upload = multer({ dest: UP, limits: { fileSize: 60 * 1024 * 1024 } });
const rooms = {};
const GRACE_MS = 10 * 60 * 1000;

const rid = () => crypto.randomBytes(6).toString('hex');
function code() {
  let c;
  do { c = String(Math.floor(1000 + Math.random() * 9000)); } while (rooms[c]);
  return c;
}
function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcast(room, obj) { room.clients.forEach(c => send(c, obj)); }
function clientList(room) {
  return [...room.clients].map(c => ({ cid: c.cid, name: c.name, muted: !!c.muted, host: c === room.host }));
}
function sendClients(room) { broadcast(room, { type: 'clients', list: clientList(room), n: room.clients.size, hostHere: !!room.host }); }
function setState(room, st) {
  room.state = Object.assign({}, st, { n: ++room.seq });
  broadcast(room, { type: 'state', state: room.state });
}
function playSong(room, id) {
  setState(room, { id, playing: true, pos: 0, at: Date.now() + 1500 });
}
function advance(room, fromId, fromN) {
  const st = room.state;
  if (!st || st.id !== fromId || st.n !== fromN || !st.playing) return;
  if (!room.songs.length) return;
  const i = room.songs.findIndex(s => s.id === fromId);
  playSong(room, room.songs[(i + 1) % room.songs.length].id);
}
function destroyRoom(c) {
  const room = rooms[c];
  if (!room) return;
  room.songs.forEach(s => fs.unlink(path.join(UP, s.id), () => {}));
  delete rooms[c];
}
function scheduleCleanup(c) {
  const room = rooms[c];
  if (!room) return;
  clearTimeout(room.timer);
  room.timer = setTimeout(() => { if (rooms[c] && rooms[c].clients.size === 0) destroyRoom(c); }, GRACE_MS);
}

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/index.html', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/bg.png', (req, res) => res.sendFile(path.join(__dirname, 'bg.png')));
app.use('/uploads', express.static(UP));

app.post('/upload/:room', upload.single('song'), (req, res) => {
  const room = rooms[req.params.room];
  if (!room || !req.file || req.get('x-host-token') !== room.hostToken) {
    if (req.file) fs.unlink(req.file.path, () => {});
    return res.status(400).json({ error: 'bad' });
  }
  room.songs.push({
    id: req.file.filename,
    name: Buffer.from(req.file.originalname, 'latin1').toString('utf8'),
    url: '/uploads/' + req.file.filename
  });
  broadcast(room, { type: 'songs', songs: room.songs });
  res.json({ ok: true });
});

wss.on('connection', ws => {
  ws.cid = rid();
  ws.name = 'फ़ोन';
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.type === 'ping') return send(ws, { type: 'pong', t0: m.t0, ts: Date.now() });

    if (m.type === 'create') {
      const c = code();
      const room = { host: ws, hostToken: rid() + rid(), clients: new Set([ws]), songs: [], state: null, master: 1, seq: 0, timer: null };
      rooms[c] = room;
      ws.room = c; ws.isHost = true; ws.name = (m.name || 'होस्ट').slice(0, 20);
      send(ws, { type: 'created', code: c, token: room.hostToken, cid: ws.cid });
      send(ws, { type: 'master', v: 1 });
      return sendClients(room);
    }

    if (m.type === 'join') {
      const room = rooms[m.code];
      if (!room) return send(ws, { type: 'error', msg: 'bad_code' });
      clearTimeout(room.timer);
      ws.room = m.code; ws.name = (m.name || 'फ़ोन').slice(0, 20);
      const isHost = !!m.token && m.token === room.hostToken;
      if (isHost) { room.host = ws; ws.isHost = true; } else ws.isHost = false;
      room.clients.add(ws);
      send(ws, { type: 'joined', code: m.code, isHost, cid: ws.cid });
      send(ws, { type: 'songs', songs: room.songs });
      send(ws, { type: 'master', v: room.master });
      if (room.state) send(ws, { type: 'state', state: room.state });
      return sendClients(room);
    }

    const room = rooms[ws.room];
    if (!room) return;

    if (m.type === 'ended') return advance(room, m.id, m.n);
    if (m.type === 'name') { ws.name = String(m.name || '').slice(0, 20) || ws.name; return sendClients(room); }

    if (!ws.isHost) return;
    if (m.type === 'state') {
      const s = m.state;
      if (!s || !room.songs.some(x => x.id === s.id)) return;
      return setState(room, { id: s.id, playing: !!s.playing, pos: +s.pos || 0, at: +s.at || Date.now() });
    }
    if (m.type === 'master') {
      room.master = Math.max(0, Math.min(1, +m.v));
      return broadcast(room, { type: 'master', v: room.master });
    }
    if (m.type === 'mute') {
      const t = [...room.clients].find(c => c.cid === m.cid);
      if (t) { t.muted = !!m.muted; send(t, { type: 'mute', muted: t.muted }); sendClients(room); }
      return;
    }
    if (m.type === 'move') {
      const i = room.songs.findIndex(s => s.id === m.id);
      const j = i + (m.dir < 0 ? -1 : 1);
      if (i < 0 || j < 0 || j >= room.songs.length) return;
      const t = room.songs[i]; room.songs[i] = room.songs[j]; room.songs[j] = t;
      return broadcast(room, { type: 'songs', songs: room.songs });
    }
    if (m.type === 'remove') {
      const i = room.songs.findIndex(s => s.id === m.id);
      if (i < 0) return;
      const was = room.state && room.state.id === m.id;
      const wasPlaying = was && room.state.playing;
      fs.unlink(path.join(UP, m.id), () => {});
      room.songs.splice(i, 1);
      broadcast(room, { type: 'songs', songs: room.songs });
      if (was) {
        if (room.songs.length && wasPlaying) playSong(room, room.songs[i % room.songs.length].id);
        else { room.state = null; broadcast(room, { type: 'state', state: { id: null, playing: false, pos: 0, at: Date.now(), n: ++room.seq } }); }
      }
    }
  });

  ws.on('close', () => {
    const c = ws.room;
    const room = rooms[c];
    if (!room) return;
    room.clients.delete(ws);
    if (room.host === ws) room.host = null;
    sendClients(room);
    if (room.clients.size === 0) scheduleCleanup(c);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('chal raha hai ' + PORT));
