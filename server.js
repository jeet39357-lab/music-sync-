const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const multer = require('multer');
const compression = require('compression');
const { WebSocketServer } = require('ws');

const app = express();
app.use(compression());
const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 65536 });

const UP = path.join(__dirname, 'uploads');
const DB = path.join(__dirname, 'rooms.json');
if (!fs.existsSync(UP)) fs.mkdirSync(UP);

const MAX_FILE = 80 * 1024 * 1024;
const MAX_ROOM = 400 * 1024 * 1024;
const GRACE_MS = 10 * 60 * 1000;
const LEAD_MS = 1500; /* अगला गाना इतना पहले शुरू होगा */

const upload = multer({
  dest: UP,
  limits: { fileSize: MAX_FILE },
  fileFilter: (req, file, cb) => {
    const ok = /^audio\//.test(file.mimetype) || /\.(mp3|m4a|aac|wav|ogg|opus|flac|weba)$/i.test(file.originalname);
    cb(null, ok);
  }
});

const rooms = {};
const rid = n => crypto.randomBytes(n || 6).toString('hex');
function code() {
  let c;
  do { c = String(100000 + Math.floor(Math.random() * 900000)); } while (rooms[c]);
  return c;
}

/* गलत कोड बार-बार डालने वाले को रोकना */
const fails = {};
function blocked(ip) {
  const f = fails[ip];
  if (!f) return false;
  if (Date.now() > f.until) { delete fails[ip]; return false; }
  return f.n >= 8;
}
function fail(ip) {
  const f = fails[ip] = fails[ip] || { n: 0, until: 0 };
  f.n++; f.until = Date.now() + 5 * 60 * 1000;
}

/* कमरे डिस्क पर सेव, ताकि सर्वर रीस्टार्ट पर भी रहें */
let saveT = null;
function persist() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    const o = {};
    for (const c in rooms) {
      const r = rooms[c];
      o[c] = { hostToken: r.hostToken, songs: r.songs, pending: r.pending, mode: r.mode, ctl: r.ctl };
    }
    fs.writeFile(DB, JSON.stringify(o), () => {});
  }, 500);
}

function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcast(room, obj) { room.clients.forEach(c => send(c, obj)); }
function clientList(room) {
  return [...room.clients].map(c => ({
    cid: c.cid, name: c.name, avatar: c.avatar || '', muted: !!c.muted,
    host: c === room.host, drift: c.drift == null ? null : c.drift
  }));
}
function sendClients(room) {
  broadcast(room, { type: 'clients', list: clientList(room), n: room.clients.size, hostHere: !!room.host });
}
function roomSize(room) {
  return room.songs.concat(room.pending).reduce((a, s) => a + (s.size || 0), 0);
}

/* होस्ट के कंट्रोल: आवाज़, बास, ट्रेबल, साउंड मोड, लाइट. ये सब फ़ोन पर लागू होते हैं */
function defaultCtl() { return { vol: 1, bass: 0, treble: 0, eq: 'n', beat: true }; }
function cleanCtl(m, old) {
  const c = Object.assign({}, old || defaultCtl());
  if (m.vol != null) c.vol = Math.max(0, Math.min(1, +m.vol || 0));
  if (m.bass != null) c.bass = Math.max(0, Math.min(12, Math.round(+m.bass || 0)));
  if (m.treble != null) c.treble = Math.max(0, Math.min(12, Math.round(+m.treble || 0)));
  if (m.eq != null) c.eq = ['n', 'p', 'v'].includes(m.eq) ? m.eq : 'n';
  if (m.beat != null) c.beat = !!m.beat;
  return c;
}

/* state में next: अगला गाना पहले से तय, ताकि सबके फ़ोन उसे ठीक एक ही पल पर शुरू करें */
function pickNext(room, fromId) {
  const nid = nextId(room, fromId, false);
  return nid;
}
function setState(room, st) {
  room.state = Object.assign({}, st, { n: ++room.seq });
  room.state.next = room.state.playing && room.state.id ? pickNext(room, room.state.id) : null;
  broadcast(room, { type: 'state', state: room.state });
}
function playSong(room, id) {
  setState(room, { id, playing: true, pos: 0, at: Date.now() + 1500 });
}
function nextId(room, fromId, force) {
  const L = room.songs;
  if (!L.length) return null;
  const i = L.findIndex(s => s.id === fromId);
  if (!force && room.mode.repeat === 'one') return fromId;
  if (room.mode.shuffle && L.length > 1) {
    let j;
    do { j = Math.floor(Math.random() * L.length); } while (j === i);
    return L[j].id;
  }
  if (!force && i + 1 >= L.length && room.mode.repeat === 'off') return null;
  return L[(i + 1) % L.length].id;
}

/* गाना ख़त्म होने पर: क्लाइंट 'ended' भेजता है. अगर अगला गाना पहले से शुरू हो चुका है तो कुछ नहीं करना */
function advance(room, fromId, fromN) {
  const st = room.state;
  if (!st || st.id !== fromId || st.n !== fromN || !st.playing) return;
  const nid = st.next || nextId(room, fromId, false);
  if (nid) {
    /* अगर पिछले गाने से ठीक आगे का समय आ चुका है, तो बिना गैप के शुरू करो */
    setState(room, { id: nid, playing: true, pos: 0, at: Date.now() + 300 });
  } else {
    setState(room, { id: fromId, playing: false, pos: 0, at: Date.now() });
  }
}

function killFile(id) { fs.unlink(path.join(UP, path.basename(String(id))), () => {}); }
function destroyRoom(c) {
  const room = rooms[c];
  if (!room) return;
  room.songs.concat(room.pending).forEach(s => killFile(s.id));
  delete rooms[c];
  persist();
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
app.get('/manifest.json', (req, res) => res.sendFile(path.join(__dirname, 'manifest.json')));
app.get('/sw.js', (req, res) => { res.set('Service-Worker-Allowed', '/'); res.sendFile(path.join(__dirname, 'sw.js')); });
app.get('/icon-192.png', (req, res) => res.sendFile(path.join(__dirname, 'icon-192.png')));
app.get('/icon-512.png', (req, res) => res.sendFile(path.join(__dirname, 'icon-512.png')));
app.use('/uploads', express.static(UP, { maxAge: '1d' }));

/* अपलोड: होस्ट सीधा, बाकी फोन रिक्वेस्ट बनकर */
app.post('/upload/:room', (req, res) => {
  const room = rooms[req.params.room];
  if (!room) return res.status(404).json({ error: 'room' });
  const isHostReq = req.get('x-host-token') && req.get('x-host-token') === room.hostToken;
  const guest = [...room.clients].find(c => c.cid === req.get('x-cid'));
  if (!isHostReq && !guest) return res.status(403).json({ error: 'auth' });
  upload.single('song')(req, res, err => {
    if (err || !req.file) return res.status(400).json({ error: 'bad' });
    if (roomSize(room) + req.file.size > MAX_ROOM) {
      killFile(req.file.filename);
      return res.status(413).json({ error: 'full' });
    }
    const song = {
      id: req.file.filename,
      name: Buffer.from(req.file.originalname, 'latin1').toString('utf8'),
      url: '/uploads/' + req.file.filename,
      size: req.file.size
    };
    if (isHostReq) {
      room.songs.push(song);
      broadcast(room, { type: 'songs', songs: room.songs });
    } else {
      song.by = guest.name;
      room.pending.push(song);
      send(room.host, { type: 'pending', list: room.pending });
    }
    persist();
    res.json({ ok: true });
  });
});

wss.on('connection', (ws, req) => {
  ws.cid = rid();
  ws.name = 'फ़ोन';
  ws.alive = true;
  ws.ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.type === 'ping') return send(ws, { type: 'pong', t0: m.t0, ts: Date.now() });

    if (m.type === 'create') {
      if (Object.keys(rooms).length >= 300) return send(ws, { type: 'error', msg: 'busy' });
      const c = code();
      const room = { host: ws, hostToken: rid() + rid(), clients: new Set([ws]), songs: [], pending: [],
        state: null, seq: 0, mode: { shuffle: false, repeat: 'all' }, ctl: defaultCtl(), timer: null };
      rooms[c] = room;
      ws.room = c; ws.isHost = true;
      ws.name = String(m.name || 'होस्ट').slice(0, 20);
      ws.avatar = String(m.avatar || '').slice(0, 4);
      send(ws, { type: 'created', code: c, token: room.hostToken, cid: ws.cid });
      send(ws, { type: 'mode', mode: room.mode });
      send(ws, { type: 'ctl', ctl: room.ctl });
      persist();
      return sendClients(room);
    }

    if (m.type === 'join') {
      if (blocked(ws.ip)) return send(ws, { type: 'error', msg: 'blocked' });
      const room = rooms[String(m.code)];
      if (!room) { fail(ws.ip); return send(ws, { type: 'error', msg: 'bad_code' }); }
      clearTimeout(room.timer);
      ws.room = String(m.code);
      ws.name = String(m.name || 'फ़ोन').slice(0, 20);
      ws.avatar = String(m.avatar || '').slice(0, 4);
      const isHost = !!m.token && m.token === room.hostToken;
      if (isHost) { room.host = ws; ws.isHost = true; } else ws.isHost = false;
      room.clients.add(ws);
      send(ws, { type: 'joined', code: ws.room, isHost, cid: ws.cid });
      send(ws, { type: 'songs', songs: room.songs });
      send(ws, { type: 'mode', mode: room.mode });
      send(ws, { type: 'ctl', ctl: room.ctl });
      if (isHost) send(ws, { type: 'pending', list: room.pending });
      if (room.state) send(ws, { type: 'state', state: room.state });
      return sendClients(room);
    }

    const room = rooms[ws.room];
    if (!room) return;

    if (m.type === 'ended') return advance(room, m.id, m.n);
    if (m.type === 'name') {
      ws.name = String(m.name || '').slice(0, 20) || ws.name;
      ws.avatar = String(m.avatar || '').slice(0, 4);
      return sendClients(room);
    }
    if (m.type === 'sync') {
      ws.drift = Math.max(-5000, Math.min(5000, Math.round(+m.err || 0)));
      if (Date.now() - (room.lastC || 0) > 4000) { room.lastC = Date.now(); sendClients(room); }
      return;
    }

    if (!ws.isHost) return;

    if (m.type === 'ctl') {
      room.ctl = cleanCtl(m, room.ctl);
      persist();
      return broadcast(room, { type: 'ctl', ctl: room.ctl });
    }
    if (m.type === 'state') {
      const s = m.state;
      if (!s || !room.songs.some(x => x.id === s.id)) return;
      return setState(room, { id: s.id, playing: !!s.playing, pos: +s.pos || 0, at: +s.at || Date.now() });
    }
    if (m.type === 'skip') {
      if (!room.songs.length) return;
      const cur = room.state && room.state.id;
      const i = room.songs.findIndex(s => s.id === cur);
      if (m.dir < 0) return playSong(room, room.songs[(i - 1 + room.songs.length) % room.songs.length].id);
      return playSong(room, nextId(room, cur, true));
    }
    if (m.type === 'mode') {
      room.mode.shuffle = !!m.shuffle;
      room.mode.repeat = ['off', 'all', 'one'].includes(m.repeat) ? m.repeat : 'all';
      /* मोड बदला तो अगला गाना फिर से तय करो */
      if (room.state && room.state.playing) {
        room.state.next = pickNext(room, room.state.id);
        broadcast(room, { type: 'next', id: room.state.id, n: room.state.n, next: room.state.next });
      }
      persist();
      return broadcast(room, { type: 'mode', mode: room.mode });
    }
    if (m.type === 'mute') {
      const t = [...room.clients].find(c => c.cid === m.cid);
      if (t) { t.muted = !!m.muted; send(t, { type: 'mute', muted: t.muted }); sendClients(room); }
      return;
    }
    if (m.type === 'move') {
      const i = room.songs.findIndex(s => s.id === m.id);
      const j = typeof m.to === 'number' ? m.to : i + (m.dir < 0 ? -1 : 1);
      if (i < 0 || j < 0 || j >= room.songs.length) return;
      const [it] = room.songs.splice(i, 1);
      room.songs.splice(j, 0, it);
      persist();
      return broadcast(room, { type: 'songs', songs: room.songs });
    }
    if (m.type === 'approve' || m.type === 'reject') {
      const i = room.pending.findIndex(s => s.id === m.id);
      if (i < 0) return;
      const [s] = room.pending.splice(i, 1);
      if (m.type === 'approve') { room.songs.push(s); broadcast(room, { type: 'songs', songs: room.songs }); }
      else killFile(s.id);
      persist();
      return send(ws, { type: 'pending', list: room.pending });
    }
    if (m.type === 'makehost') {
      const t = [...room.clients].find(c => c.cid === m.cid);
      if (!t || t === ws) return;
      room.hostToken = rid() + rid();
      room.host = t; ws.isHost = false; t.isHost = true;
      send(t, { type: 'newhost', token: room.hostToken });
      send(t, { type: 'pending', list: room.pending });
      send(ws, { type: 'demoted' });
      persist();
      return sendClients(room);
    }
    if (m.type === 'remove') {
      const i = room.songs.findIndex(s => s.id === m.id);
      if (i < 0) return;
      const was = room.state && room.state.id === m.id;
      const wasPlaying = was && room.state.playing;
      killFile(room.songs[i].id);
      room.songs.splice(i, 1);
      broadcast(room, { type: 'songs', songs: room.songs });
      if (was) {
        if (room.songs.length && wasPlaying) playSong(room, room.songs[i % room.songs.length].id);
        else { room.state = null; broadcast(room, { type: 'state', state: { id: null, playing: false, pos: 0, at: Date.now(), n: ++room.seq } }); }
      }
      persist();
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

/* मरे हुए कनेक्शन हटाना */
setInterval(() => {
  wss.clients.forEach(w => {
    if (w.alive === false) return w.terminate();
    w.alive = false;
    try { w.ping(); } catch (e) {}
  });
}, 25000);

/* सर्वर रीस्टार्ट के बाद कमरे वापस लाना */
try {
  const o = JSON.parse(fs.readFileSync(DB, 'utf8'));
  for (const c in o) {
    rooms[c] = {
      host: null, hostToken: o[c].hostToken, clients: new Set(),
      songs: (o[c].songs || []).filter(s => fs.existsSync(path.join(UP, s.id))),
      pending: o[c].pending || [], state: null, seq: 0,
      mode: o[c].mode || { shuffle: false, repeat: 'all' },
      ctl: o[c].ctl || defaultCtl(), timer: null
    };
    scheduleCleanup(c);
  }
} catch (e) {}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('chal raha hai ' + PORT));
