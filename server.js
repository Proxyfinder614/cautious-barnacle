const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_MEMBERS = 25;      // video goes browser-to-browser, so keep rooms small
const MAX_SPEAKERS = 8;
const MAX_ROOMS = 200;
const EMPTY_ROOM_MS = 10 * 60 * 1000;
const MAX_FILE = 5 * 1024 * 1024;           // per upload
const MAX_ROOM_FILES = 25 * 1024 * 1024;    // per room
const MAX_ALL_FILES = 150 * 1024 * 1024;    // whole server (files are kept in memory)
const PUBLIC_UPLOADS = process.env.PUBLIC_UPLOADS !== 'off';
const INLINE_TYPES = new Set(['image/png', 'image/jpeg', 'image/gif', 'image/webp', 'video/mp4', 'video/webm',
  'audio/mpeg', 'audio/mp4', 'audio/ogg', 'audio/wav', 'audio/webm']);
const files = new Map();
let fileBytes = 0, pendingBytes = 0;

const rooms = new Map();
const newId = (n = 6) => crypto.randomBytes(n).toString('base64url');
const clean = (s, max) => String(s ?? '').replace(/[\u0000-\u001f\u007f\u202a-\u202e\u2066-\u2069]/g, ' ').trim().slice(0, max);

function makeRoom(id, name, isPublic, ownerKey) {
  const room = { id, name, isPublic, ownerKey, open: id === 'open', members: new Map(), history: [], banned: new Set(), timer: null };
  rooms.set(id, room);
  return room;
}
makeRoom('open', 'The Open Room', true, null);

function dropFile(id) {
  const f = files.get(id);
  if (!f) return;
  fileBytes -= f.data.length;
  files.delete(id);
}
function removeMessage(room, id) {
  const i = room.history.findIndex(e => e.id === id);
  if (i < 0) return;
  const [entry] = room.history.splice(i, 1);
  if (entry.file) dropFile(entry.file.id);
  broadcast(room, { type: 'deleted', id });
}
function post(room, entry) {
  room.history.push(entry);
  if (room.history.length > 50) removeMessage(room, room.history[0].id);
  broadcast(room, { type: 'chat', ...entry });
}
const uploadsAllowed = room => PUBLIC_UPLOADS || !room.isPublic;

function upload(req, res) {
  const q = new URL(req.url, 'http://x').searchParams;
  const reply = (code, error) => {
    res.writeHead(code, { 'Content-Type': 'application/json', Connection: 'close' });
    res.end(JSON.stringify(error ? { error } : { ok: true }));
  };
  const find = () => {
    for (const room of rooms.values())
      for (const member of room.members.values())
        if (member.token === req.headers['x-token']) return { room, member };
  };
  const found = find();
  if (!found) return reply(403, 'Join a room first.');
  if (!uploadsAllowed(found.room)) return reply(403, 'Uploads are turned off in public rooms.');
  const size = Number(req.headers['content-length']);
  if (!size || size > MAX_FILE) return reply(413, 'Files must be 5 MB or smaller.');
  const now = Date.now();
  if (now - (found.member.lastUpload || 0) < 3000) return reply(429, 'Wait a few seconds between uploads.');
  if (pendingBytes + size > 30 * 1024 * 1024) return reply(503, 'Server is busy. Try again.');
  found.member.lastUpload = now;
  pendingBytes += size;
  const chunks = [];
  let got = 0;
  req.on('data', c => { got += c.length; chunks.push(c); });
  req.on('close', () => { pendingBytes -= size; });
  req.on('error', () => {});
  req.on('end', () => {
    const again = find();   // they may have left or been kicked mid-upload
    if (!again || got !== size) return reply(403, 'Upload cancelled.');
    const { room, member } = again;
    // make room by removing the oldest files
    const roomBytes = () => room.history.reduce((n, e) => n + (e.file?.size || 0), 0);
    while (roomBytes() + size > MAX_ROOM_FILES) removeMessage(room, room.history.find(e => e.file).id);
    while (fileBytes + size > MAX_ALL_FILES) {
      const [id, f] = files.entries().next().value;
      removeMessage(f.room, f.messageId);
      dropFile(id);
    }
    const id = newId(18), messageId = newId();
    const name = clean(q.get('name'), 80) || 'file';
    const type = INLINE_TYPES.has(q.get('type')) ? q.get('type') : 'application/octet-stream';
    files.set(id, { data: Buffer.concat(chunks), name, type, room, messageId });
    fileBytes += size;
    post(room, { id: messageId, from: member.id, name: member.name, text: '', at: Date.now(), file: { id, name, type, size } });
    reply(200);
  });
}

function download(req, res, id) {
  const f = files.get(id);
  if (!f) { res.writeHead(404); return res.end('This file is no longer available.'); }
  const headers = {
    'Content-Type': f.type,
    'Content-Disposition': `${INLINE_TYPES.has(f.type) ? 'inline' : 'attachment'}; filename*=UTF-8''${encodeURIComponent(f.name.toWellFormed?.() ?? f.name).replace(/'/g, '%27')}`,
    'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "default-src 'none'; sandbox",
    'Accept-Ranges': 'bytes',
    'Cache-Control': 'private, no-store',
  };
  const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
  let start = 0, end = f.data.length - 1, code = 200;
  if (range && (range[1] || range[2])) {   // video and audio seeking
    if (range[1]) { start = +range[1]; if (range[2]) end = Math.min(+range[2], end); }
    else start = Math.max(0, f.data.length - +range[2]);
    if (start > end) { res.writeHead(416, { 'Content-Range': `bytes */${f.data.length}` }); return res.end(); }
    code = 206;
    headers['Content-Range'] = `bytes ${start}-${end}/${f.data.length}`;
  }
  headers['Content-Length'] = end - start + 1;
  res.writeHead(code, headers);
  res.end(f.data.subarray(start, end + 1));
}

function expireIfEmpty(room) {
  if (room.open || room.members.size) return;
  clearTimeout(room.timer);
  room.timer = setTimeout(() => {
    room.history.forEach(e => e.file && dropFile(e.file.id));
    rooms.delete(room.id);
    sendLobby();
  }, EMPTY_ROOM_MS);
}

// ---------- Website files (built into the server) ----------
const PAGES = {
'index.html': `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Open Mic — chat rooms</title>
  <link rel="stylesheet" href="/style.css">
</head>
<body>
  <header>
    <a href="/" id="home" class="logo"><span></span>Open Mic</a>
    <button id="nameBtn" class="ghost">Set name</button>
  </header>

  <main id="lobby" hidden>
    <section class="hero">
      <h1>Pull up a chair.</h1>
      <p>Chat by text, jump on mic, or start a room of your own.</p>
      <button id="openRoomBtn" class="primary big">Join the Open Room</button>
      <button id="newCallBtn" class="big">📞 Private call</button>
    </section>
    <form id="createForm" class="card">
      <h2>Start a room</h2>
      <input id="roomName" maxlength="40" placeholder="Room name" required>
      <label><input type="checkbox" id="isPublic" checked> Public — show it in the list</label>
      <button class="primary">Create room</button>
    </form>
    <section>
      <h2>Live rooms</h2>
      <ul id="roomList"></ul>
    </section>
  </main>

  <main id="room" hidden>
    <div class="roombar">
      <div>
        <h2 id="title"></h2>
        <small id="subtitle"></small>
      </div>
      <div class="actions">
        <button id="shareBtn">Share link</button>
        <button id="leaveBtn" class="danger">Leave</button>
      </div>
    </div>
    <div class="layout">
      <section class="stagewrap">
        <div id="stage"></div>
        <p id="emptyStage">No one is on mic yet.</p>
        <div class="controls">
          <button id="micAudio" class="primary">Join with mic</button>
          <button id="micVideo" class="primary">Join with camera</button>
          <button id="handBtn">✋ Raise hand</button>
          <button id="muteBtn">Mute</button>
          <button id="camBtn">Camera off</button>
          <button id="stepDown">Leave mic</button>
          <button id="hearBtn" class="primary">🔊 Tap to hear</button>
        </div>
      </section>
      <aside>
        <h3>People <span id="count"></span></h3>
        <ul id="people"></ul>
        <h3>Chat</h3>
        <div id="messages" aria-live="polite"></div>
        <form id="chatForm">
          <button type="button" id="attachBtn" title="Upload a file (5 MB max)" aria-label="Upload a file">📎</button>
          <input type="file" id="fileInput" hidden>
          <input id="chatInput" maxlength="500" placeholder="Say something…" autocomplete="off">
          <button class="primary">Send</button>
        </form>
      </aside>
    </div>
  </main>

  <dialog id="nameDialog">
    <form method="dialog">
      <h2>What should people call you?</h2>
      <input id="nameInput" maxlength="24" placeholder="Your name" required>
      <button class="primary">Continue</button>
    </form>
  </dialog>
  <dialog id="callDialog">
    <form method="dialog">
      <h2 id="callFrom"></h2>
      <button value="accept" class="primary">Accept</button>
      <button value="decline" class="danger">Decline</button>
    </form>
  </dialog>
  <div id="toast" role="status" hidden></div>
  <script src="/app.js"></script>
</body>
</html>
`,
'style.css': `:root { --bg:#14111f; --card:#1f1b2e; --line:#332d4a; --text:#f4f1ff; --dim:#a39dbd; --accent:#ffb545; --danger:#ff6b6b; }
* { box-sizing:border-box; }
[hidden] { display:none !important; }
body { margin:0; background:var(--bg); color:var(--text); font:15px/1.45 system-ui, sans-serif; }
header { display:flex; justify-content:space-between; align-items:center; padding:12px 20px; border-bottom:1px solid var(--line); }
.logo { color:var(--text); text-decoration:none; font-weight:800; font-size:20px; display:flex; gap:8px; align-items:center; }
.logo span { width:12px; height:12px; border-radius:50%; background:var(--accent); box-shadow:0 0 12px var(--accent); }
h1 { font-size:clamp(32px,6vw,52px); margin:0 0 4px; letter-spacing:-1px; }
h2 { margin:0 0 10px; font-size:20px; } h3 { margin:14px 0 8px; font-size:14px; color:var(--dim); }
button, input { font:inherit; color:var(--text); border-radius:10px; border:1px solid var(--line); background:var(--card); padding:9px 14px; }
button { cursor:pointer; } button:hover { border-color:var(--accent); }
input { background:var(--bg); width:100%; }
.primary { background:var(--accent); border-color:var(--accent); color:#1b1300; font-weight:700; }
.danger { color:var(--danger); }
.ghost { background:transparent; }
.big { font-size:18px; padding:13px 24px; }
#lobby { max-width:760px; margin:0 auto; padding:32px 20px; display:grid; gap:28px; }
.hero p { color:var(--dim); margin:0 0 18px; }
.card { background:var(--card); border:1px solid var(--line); border-radius:16px; padding:20px; display:grid; gap:12px; }
label input { width:auto; margin-right:6px; }
ul { list-style:none; margin:0; padding:0; }
#roomList li { display:flex; justify-content:space-between; gap:12px; align-items:center; background:var(--card); border:1px solid var(--line); border-radius:12px; padding:12px 16px; margin-bottom:8px; }
#roomList small, #subtitle { color:var(--dim); display:block; }
#room { padding:14px; max-width:1280px; margin:0 auto; }
.roombar { display:flex; justify-content:space-between; gap:12px; flex-wrap:wrap; margin-bottom:12px; }
.roombar h2 { margin:0; overflow-wrap:anywhere; }
.actions, .controls { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
.layout { display:grid; grid-template-columns:1fr 340px; gap:14px; }
.stagewrap, aside { background:var(--card); border:1px solid var(--line); border-radius:16px; padding:14px; min-width:0; }
.stagewrap { display:flex; flex-direction:column; gap:12px; }
#stage { display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:10px; align-content:start; }
#emptyStage { color:var(--dim); text-align:center; margin:60px 0; }
.tile { position:relative; aspect-ratio:4/3; background:var(--bg); border-radius:12px; overflow:hidden; display:grid; place-items:center; }
.tile video { position:absolute; inset:0; width:100%; height:100%; object-fit:cover; }
.tile.self video { transform:scaleX(-1); }
.tile .avatar { font-size:48px; font-weight:800; color:var(--accent); }
.tile b { position:absolute; left:8px; bottom:8px; background:#000a; padding:2px 8px; border-radius:6px; font-size:13px; z-index:1; }
.controls { justify-content:center; margin-top:auto; }
#people { max-height:180px; overflow:auto; }
#people li { display:flex; gap:6px; align-items:center; flex-wrap:wrap; padding:4px 0; }
#people li span { flex:1; overflow-wrap:anywhere; }
#people button { padding:2px 8px; font-size:12px; }
#messages { height:280px; overflow:auto; background:var(--bg); border-radius:10px; padding:10px; margin-bottom:8px; overflow-wrap:anywhere; }
#messages p { margin:0 0 6px; } #messages b { color:var(--accent); margin-right:6px; }
#chatForm { display:flex; gap:8px; } #chatForm input { min-width:0; }
#messages img, #messages video { display:block; max-width:100%; max-height:220px; border-radius:8px; margin-top:4px; }
#messages audio { display:block; max-width:100%; margin-top:4px; }
#messages a { color:var(--text); }
#messages button { padding:2px 8px; font-size:12px; margin-left:6px; }
dialog { background:var(--card); color:var(--text); border:1px solid var(--line); border-radius:16px; width:min(360px,92vw); }
dialog::backdrop { background:#000a; }
dialog form { display:grid; gap:12px; }
#toast { position:fixed; bottom:20px; left:50%; transform:translateX(-50%); background:var(--text); color:var(--bg); padding:10px 16px; border-radius:10px; max-width:92vw; z-index:5; }
@media (max-width:800px) { .layout { grid-template-columns:1fr; } #emptyStage { margin:24px 0; } }
`,
'app.js': `const $ = id => document.getElementById(id);
const store = {
  get(k) { try { return localStorage.getItem(k); } catch { return null; } },
  set(k, v) { try { localStorage.setItem(k, v); } catch {} },
};
const rid = () => Math.random().toString(36).slice(2) + Math.random().toString(36).slice(2);
const clientId = store.get('clientId') || rid();
store.set('clientId', clientId);
let myName = store.get('name') || '';

let ws, you = null, room = null, members = [], token = null, returnPath = '/';
let localStream = null, pendingStream = null;
const out = new Map();   // connections where I send my media
const inc = new Map();   // connections where I receive media
let iceConfig = { iceServers: [{ urls: 'stun:stun.l.google.com:19302' }] };

const send = msg => ws?.readyState === 1 && ws.send(JSON.stringify(msg));
const roomIdFromUrl = () => location.pathname.match(/^\\/r\\/([\\w-]+)$/)?.[1] || null;

function toast(text) {
  $('toast').textContent = text;
  $('toast').hidden = false;
  clearTimeout(toast.t);
  toast.t = setTimeout(() => ($('toast').hidden = true), 3500);
}

function askName(force) {
  if (myName && !force) return Promise.resolve();
  return new Promise(done => {
    const d = $('nameDialog');
    $('nameInput').value = myName;
    d.oncancel = e => e.preventDefault();
    d.onclose = () => {
      myName = $('nameInput').value.trim() || 'Guest';
      store.set('name', myName);
      $('nameBtn').textContent = myName;
      done();
    };
    d.showModal();
  });
}

// ---------- navigation ----------
async function route() {
  resetRoom();
  const id = roomIdFromUrl();
  if (!id) { showLobby(); return send({ type: 'lobby' }); }
  await askName();
  send({ type: 'join', roomId: id, name: myName, clientId, ownerKey: store.get('owner:' + id) });
}
function go(path) { history.pushState(null, '', path); route(); }
function showLobby() { $('lobby').hidden = false; $('room').hidden = true; }

function resetRoom() {
  stopMedia();
  [...inc.keys()].forEach(id => closeConn(inc, id));
  you = room = token = null;
  if ($('callDialog').open) $('callDialog').close('');
  members = [];
  $('messages').textContent = '';
  $('stage').textContent = '';
}

// ---------- socket ----------
function connect() {
  ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host);
  ws.onopen = () => route();
  ws.onclose = () => { resetRoom(); toast('Connection lost. Reconnecting…'); setTimeout(connect, 2000); };
  ws.onmessage = e => { const m = JSON.parse(e.data); on[m.type]?.(m); };
}

const on = {
  lobby(m) { if (!roomIdFromUrl()) renderRooms(m.rooms); },
  created(m) { store.set('owner:' + m.id, m.ownerKey); go('/r/' + m.id); },
  joined(m) {
    you = m.you; room = m.room; token = m.token;
    $('attachBtn').hidden = !room.uploads;
    $('shareBtn').hidden = room.direct;
    $('lobby').hidden = true; $('room').hidden = false;
    $('title').textContent = room.name;
    $('messages').textContent = '';
    m.history.forEach(addMessage);
  },
  roster(m) { if (!you) return; members = m.members; render(); syncConnections(); },
  chat: addMessage,
  deleted(m) { document.querySelector(\`#messages p[data-id="\${CSS.escape(m.id)}"]\`)?.remove(); },
  callStarted(m) { if (!room?.call) returnPath = location.pathname; go('/r/' + m.id); },
  callInvite(m) {
    const d = $('callDialog');
    if (d.open) return send({ type: 'decline', id: m.id });
    $('callFrom').textContent = \`📞 \${m.from} wants a private call\`;
    d.returnValue = '';
    d.onclose = () => {
      if (d.returnValue === 'accept') { returnPath = location.pathname; go('/r/' + m.id); }
      else if (d.returnValue === 'decline') send({ type: 'decline', id: m.id });
    };
    d.showModal();
  },
  declined() { toast('They declined the call.'); },
  error(m) { toast(m.text); if (pendingStream) { stopTracks(pendingStream); pendingStream = null; } },
  gone(m) { toast(m.text); history.pushState(null, '', '/'); resetRoom(); showLobby(); send({ type: 'lobby' }); },
  invited() { toast('The owner invited you to the mic. Press a "Join" button to accept.'); },
  offStage() { stopMedia(); toast('The owner moved you off the mic.'); },
  onStage() { localStream = pendingStream; pendingStream = null; render(); syncConnections(); },
  signal: onSignal,
};

// ---------- media ----------
async function takeMic(video) {
  if (!navigator.mediaDevices?.getUserMedia) return toast('Mic and camera need HTTPS (or localhost).');
  const joinedAs = you;
  let stream;
  try {
    stream = await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true },
      video: video ? { width: { ideal: 640 }, height: { ideal: 480 }, frameRate: { max: 24 } } : false,
    });
  } catch { return toast('Could not use your mic or camera. Check browser permissions.'); }
  if (!joinedAs || you !== joinedAs || localStream) return stopTracks(stream);
  pendingStream = stream;
  send({ type: 'takeMic' });
}
const stopTracks = s => s.getTracks().forEach(t => t.stop());
function stopMedia() {
  if (localStream) stopTracks(localStream);
  if (pendingStream) stopTracks(pendingStream);
  localStream = pendingStream = null;
  [...out.keys()].forEach(id => closeConn(out, id));
}

// ---------- WebRTC ----------
function closeConn(map, id) {
  map.get(id)?.pc.close();
  map.delete(id);
}

function newConn(map, peerId, cid, dir) {
  const conn = { pc: new RTCPeerConnection(iceConfig), cid, queue: [], stream: null };
  map.set(peerId, conn);
  conn.pc.onicecandidate = e => e.candidate && send({ type: 'signal', to: peerId, dir, cid, data: { candidate: e.candidate } });
  conn.pc.onconnectionstatechange = () => {
    // retry a failed outgoing connection
    if (dir === 'pub' && conn.pc.connectionState === 'failed' && map.get(peerId) === conn) {
      closeConn(map, peerId);
      setTimeout(syncConnections, 3000);
    }
  };
  return conn;
}

function syncConnections() {
  const here = new Map(members.map(m => [m.id, m]));
  [...out.keys()].forEach(id => { if (!here.has(id) || !localStream) closeConn(out, id); });
  [...inc.keys()].forEach(id => { if (!here.get(id)?.onStage) closeConn(inc, id); });
  if (localStream && here.get(you)?.onStage) {
    members.forEach(m => { if (m.id !== you && !out.has(m.id)) publishTo(m.id); });
  }
}

async function publishTo(peerId) {
  const conn = newConn(out, peerId, rid(), 'pub');
  localStream.getTracks().forEach(t => conn.pc.addTrack(t, localStream));
  try {
    await conn.pc.setLocalDescription(await conn.pc.createOffer());
    send({ type: 'signal', to: peerId, dir: 'pub', cid: conn.cid, data: { sdp: conn.pc.localDescription } });
  } catch (e) { if (out.get(peerId) === conn) console.warn(e); }
}

async function onSignal({ from, dir, cid, data }) {
  const receiving = dir === 'pub';
  const map = receiving ? inc : out;
  let conn = map.get(from);
  try {
    if (receiving && data.sdp) {
      closeConn(inc, from);
      conn = newConn(inc, from, cid, 'sub');
      conn.pc.ontrack = e => { conn.stream = e.streams[0]; render(); };
      await conn.pc.setRemoteDescription(data.sdp);
      await flush(conn);
      await conn.pc.setLocalDescription(await conn.pc.createAnswer());
      send({ type: 'signal', to: from, dir: 'sub', cid, data: { sdp: conn.pc.localDescription } });
      return;
    }
    if (!conn || conn.cid !== cid) return;
    if (data.sdp) { await conn.pc.setRemoteDescription(data.sdp); await flush(conn); }
    else if (data.candidate) {
      if (conn.pc.remoteDescription) await conn.pc.addIceCandidate(data.candidate);
      else conn.queue.push(data.candidate);
    }
  } catch (e) { console.warn(e); }
}
async function flush(conn) {
  for (const c of conn.queue.splice(0)) await conn.pc.addIceCandidate(c);
}

// ---------- rendering ----------
const el = (tag, text, cls) => {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  if (cls) node.className = cls;
  return node;
};
function button(text, onclick, cls) {
  const b = el('button', text, cls);
  b.onclick = onclick;
  return b;
}

function renderRooms(rooms) {
  $('roomList').replaceChildren(...rooms.map(r => {
    const li = el('li'), info = el('div');
    info.append(el('strong', r.name), el('small', \`\${r.people} here · \${r.onMic} on mic\`));
    li.append(info, button('Join', () => go('/r/' + r.id)));
    return li;
  }));
}

function addMessage(m) {
  const box = $('messages');
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 60;
  const p = el('p');
  p.dataset.id = m.id;
  p.append(el('b', m.name), el('span', m.text));
  const mine = m.from === you;
  if (mine || members.find(x => x.id === you)?.owner) p.append(button('Delete', () => send({ type: 'deleteMessage', id: m.id })));
  if (m.file) p.append(fileView(m.file, mine, box));
  box.append(p);
  while (box.children.length > 200) box.firstChild.remove();
  if (nearBottom || mine) box.scrollTop = box.scrollHeight;
}

function fileView(file, mine, box) {
  const url = '/f/' + file.id;
  const kind = file.type.split('/')[0];
  const link = el('a', \`📄 \${file.name} (\${Math.ceil(file.size / 1024)} KB)\`);
  link.href = url;
  link.download = file.name;
  if (!['image', 'video', 'audio'].includes(kind)) { const d = el('div'); d.append(link); return d; }
  const media = () => {
    const node = el(kind === 'image' ? 'img' : kind);
    if (kind === 'image') { node.alt = file.name; node.onload = () => (box.scrollTop = box.scrollHeight); }
    else { node.controls = true; node.playsInline = true; }
    node.src = url;
    return node;
  };
  const wrap = el('div');
  if (mine || kind === 'audio') wrap.append(media());
  // pictures and video from other people stay hidden until you choose to see them
  else wrap.append(button(\`Show \${kind}: \${file.name}\`, () => wrap.replaceChildren(media())));
  return wrap;
}

async function uploadFile(file) {
  if (!file || !token) return;
  if (file.size > 5 * 1024 * 1024) return toast('Files must be 5 MB or smaller.');
  if (!file.size) return toast('That file is empty.');
  $('attachBtn').disabled = true;
  toast('Uploading…');
  try {
    const q = new URLSearchParams({ name: file.name, type: file.type });
    const res = await fetch('/upload?' + q, { method: 'POST', headers: { 'X-Token': token }, body: file });
    const body = await res.json();
    toast(res.ok ? 'Sent.' : body.error);
  } catch { toast('Upload failed. Try again.'); }
  $('attachBtn').disabled = false;
}

function render() {
  const me = members.find(m => m.id === you);
  if (!me) return;
  $('subtitle').textContent = room.call ? (members.length < 2 ? 'Waiting for the other person…' : 'Only the two of you are in this call') : room.open ? 'Open to everyone — anyone can take the mic'
    : \`\${room.isPublic ? 'Public' : 'Link-only'} room · \${me.owner ? 'you are the owner' : 'the owner chooses who speaks'}\`;
  $('count').textContent = \`(\${members.length})\`;

  $('people').replaceChildren(...members.map(m => {
    const li = el('li');
    const tags = (m.owner ? ' 👑' : '') + (m.onStage ? ' 🎙️' : '') + (m.hand ? ' ✋' : '') + (m.id === you ? ' (you)' : '');
    li.append(el('span', m.name + tags));
    if (!room.call && m.id !== you) li.append(button('📞 Call', () => send({ type: 'call', to: m.id })));
    if (me.owner && m.id !== you) {
      if (m.onStage) li.append(button('Remove mic', () => send({ type: 'unmic', id: m.id })));
      else if (m.invited) li.append(button('Cancel invite', () => send({ type: 'unmic', id: m.id })));
      else li.append(button('Add to mic', () => send({ type: 'invite', id: m.id })));
      li.append(button('Kick', () => confirm(\`Remove \${m.name} from the room?\`) && send({ type: 'kick', id: m.id }), 'danger'));
    }
    return li;
  }));

  // video tiles: reuse existing ones so playback doesn't restart
  const stage = $('stage');
  const speakers = members.filter(m => m.onStage);
  [...stage.children].forEach(t => { if (!speakers.some(s => s.id === t.dataset.id)) t.remove(); });
  speakers.forEach(s => {
    let tile = [...stage.children].find(t => t.dataset.id === s.id);
    if (!tile) {
      tile = el('div', null, 'tile' + (s.id === you ? ' self' : ''));
      tile.dataset.id = s.id;
      const video = el('video');
      video.autoplay = true;
      video.playsInline = true;
      video.muted = s.id === you;
      tile.append(el('span', s.name.slice(0, 1).toUpperCase(), 'avatar'), video, el('b', s.name));
      stage.append(tile);
    }
    const video = tile.querySelector('video');
    const stream = s.id === you ? localStream : inc.get(s.id)?.stream;
    if (video.srcObject !== (stream || null)) {
      video.srcObject = stream || null;
      if (stream) video.play().catch(err => { if (err.name === 'NotAllowedError') $('hearBtn').hidden = false; });
    }
  });
  $('emptyStage').hidden = speakers.length > 0;

  const live = me.onStage && !!localStream;
  const allowed = room.open || room.call || me.owner || me.invited;
  $('micAudio').hidden = $('micVideo').hidden = live || !allowed;
  $('handBtn').hidden = live || allowed;
  $('handBtn').textContent = me.hand ? 'Lower hand' : '✋ Raise hand';
  $('muteBtn').hidden = $('stepDown').hidden = !live;
  $('camBtn').hidden = !live || !localStream.getVideoTracks().length;
  if (live) {
    $('muteBtn').textContent = localStream.getAudioTracks()[0]?.enabled ? 'Mute' : 'Unmute';
    $('camBtn').textContent = localStream.getVideoTracks()[0]?.enabled ? 'Camera off' : 'Camera on';
  }
}

// ---------- buttons ----------
const toggle = tracks => { tracks.forEach(t => (t.enabled = !t.enabled)); render(); };
$('micAudio').onclick = () => takeMic(false);
$('micVideo').onclick = () => takeMic(true);
$('handBtn').onclick = () => send({ type: 'hand' });
$('muteBtn').onclick = () => toggle(localStream.getAudioTracks());
$('camBtn').onclick = () => toggle(localStream.getVideoTracks());
$('stepDown').onclick = () => { stopMedia(); send({ type: 'leaveMic' }); };
$('hearBtn').onclick = () => { document.querySelectorAll('video').forEach(v => v.play().catch(() => {})); $('hearBtn').hidden = true; };
$('hearBtn').hidden = true;
$('leaveBtn').onclick = () => { const to = room?.call ? returnPath : '/'; returnPath = '/'; go(to); };
$('newCallBtn').onclick = async () => {
  await askName();
  returnPath = '/';
  send({ type: 'newCall' });
};
$('attachBtn').onclick = () => $('fileInput').click();
$('fileInput').onchange = () => { uploadFile($('fileInput').files[0]); $('fileInput').value = ''; };
$('home').onclick = e => { e.preventDefault(); go('/'); };
$('openRoomBtn').onclick = () => go('/r/open');
$('nameBtn').onclick = async () => { await askName(true); if (you) route(); };
$('shareBtn').onclick = async () => {
  const url = location.origin + '/r/' + room.id;
  if (navigator.share) {
    try { return await navigator.share({ title: room.name, url }); }
    catch (e) { if (e.name === 'AbortError') return; }
  }
  try { await navigator.clipboard.writeText(url); toast('Link copied!'); }
  catch { prompt('Copy this link:', url); }
};
$('createForm').onsubmit = async e => {
  e.preventDefault();
  await askName();
  send({ type: 'create', name: $('roomName').value, isPublic: $('isPublic').checked });
  $('roomName').value = '';
};
$('chatForm').onsubmit = e => {
  e.preventDefault();
  const text = $('chatInput').value.trim();
  if (text) send({ type: 'chat', text });
  $('chatInput').value = '';
};
window.onpopstate = route;

if (myName) $('nameBtn').textContent = myName;
fetch('/ice').then(r => r.json()).then(c => (iceConfig = c)).catch(() => {}).finally(connect);
`,
};

// ---------- HTTP ----------
const assets = { '/app.js': 'text/javascript', '/style.css': 'text/css' };
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/upload' && req.method === 'POST') return upload(req, res);
  const fileId = url.match(/^\/f\/([\w-]+)$/)?.[1];
  if (fileId) return download(req, res, fileId);
  if (url === '/ice') {
    const iceServers = [{ urls: 'stun:stun.l.google.com:19302' }];
    if (process.env.TURN_URL) {
      iceServers.push({ urls: process.env.TURN_URL.split(','), username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
    }
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ iceServers }));
  }
  let file, type;
  if (assets[url]) { file = url.slice(1); type = assets[url]; }
  else if (url === '/' || /^\/r\/[\w-]+$/.test(url)) { file = 'index.html'; type = 'text/html'; }
  else { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': type + '; charset=utf-8', 'X-Content-Type-Options': 'nosniff' });
  res.end(PAGES[file]);
});

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const broadcast = (room, msg) => room.members.forEach(m => send(m.ws, msg));

const lobbyList = () => [...rooms.values()]
  .filter(r => r.isPublic && (r.open || r.members.size))
  .map(r => ({ id: r.id, name: r.name, open: r.open, people: r.members.size,
               onMic: [...r.members.values()].filter(m => m.onStage).length }))
  .sort((a, b) => b.open - a.open || b.people - a.people);

function sendLobby() {
  const msg = { type: 'lobby', rooms: lobbyList() };
  wss.clients.forEach(ws => { if (!ws.room) send(ws, msg); });
}

function sendRoster(room) {
  broadcast(room, { type: 'roster', members: [...room.members.values()].map(m =>
    ({ id: m.id, name: m.name, owner: m.owner, onStage: m.onStage, hand: m.hand, invited: m.invited })) });
  sendLobby();
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  room.members.delete(ws.member.id);
  ws.room = ws.member = null;
  sendRoster(room);
  expireIfEmpty(room);
}

const speakerCount = room => [...room.members.values()].filter(m => m.onStage).length;

const handlers = {
  lobby(ws) { leave(ws); send(ws, { type: 'lobby', rooms: lobbyList() }); },

  create(ws, msg) {
    if (rooms.size >= MAX_ROOMS) return send(ws, { type: 'error', text: 'Too many rooms right now. Try again later.' });
    if (Date.now() - (ws.lastCreate || 0) < 5000) return send(ws, { type: 'error', text: 'Wait a few seconds before making another room.' });
    ws.lastCreate = Date.now();
    const name = clean(msg.name, 40) || 'Untitled room';
    const room = makeRoom(newId(), name, !!msg.isPublic, newId(18));
    expireIfEmpty(room);
    send(ws, { type: 'created', id: room.id, ownerKey: room.ownerKey });
  },

  join(ws, msg) {
    leave(ws);
    const room = rooms.get(String(msg.roomId));
    const clientId = clean(msg.clientId, 40);
    if (!room) return send(ws, { type: 'gone', text: 'That room has closed or the link is wrong.' });
    if (room.banned.has(clientId)) return send(ws, { type: 'gone', text: 'The owner removed you from this room.' });
    if (room.allowed && !room.allowed.has(clientId)) return send(ws, { type: 'gone', text: 'That call is private.' });
    if (room.members.size >= (room.call ? 2 : MAX_MEMBERS)) return send(ws, { type: 'gone', text: room.call ? 'That call already has two people.' : 'That room is full.' });
    clearTimeout(room.timer);
    const member = { id: newId(), token: newId(18), ws, clientId, name: clean(msg.name, 24) || 'Guest',
      owner: !!room.ownerKey && msg.ownerKey === room.ownerKey, onStage: false, hand: false, invited: false };
    room.members.set(member.id, member);
    ws.room = room;
    ws.member = member;
    send(ws, { type: 'joined', you: member.id, token: member.token, history: room.history,
      room: { id: room.id, name: room.name, open: room.open, isPublic: room.isPublic, call: !!room.call, direct: !!room.allowed, uploads: uploadsAllowed(room) } });
    sendRoster(room);
  },

  chat(ws, msg) {
    const { room, member } = ws;
    const text = clean(msg.text, 500);
    if (!room || !text) return;
    const now = Date.now();
    ws.times = (ws.times || []).filter(t => now - t < 5000);
    if (ws.times.length >= 8) return send(ws, { type: 'error', text: 'Slow down a little.' });
    ws.times.push(now);
    post(room, { id: newId(), from: member.id, name: member.name, text, at: now });
  },

  deleteMessage(ws, msg) {
    const { room, member } = ws;
    const entry = room?.history.find(e => e.id === msg.id);
    if (entry && (member.owner || entry.from === member.id)) removeMessage(room, entry.id);
  },

  // Private two-person calls
  newCall(ws) {
    const room = startCall(ws);
    if (room) send(ws, { type: 'callStarted', id: room.id });
  },
  call(ws, msg) {
    const { room, member } = ws;
    const target = room?.members.get(msg.to);
    if (!target || target === member || room.call) return;
    const call = startCall(ws);
    if (!call) return;
    call.allowed = new Set([member.clientId, target.clientId]);
    send(target.ws, { type: 'callInvite', id: call.id, from: member.name });
    send(ws, { type: 'callStarted', id: call.id });
  },
  decline(ws, msg) {
    const call = rooms.get(String(msg.id));
    if (call?.allowed?.has(ws.member?.clientId)) broadcast(call, { type: 'declined' });
  },

  // Ask to speak (or step on stage if allowed)
  takeMic(ws) {
    const { room, member } = ws;
    if (!room || member.onStage) return;
    if (!(room.open || room.call || member.owner || member.invited)) return;
    if (speakerCount(room) >= MAX_SPEAKERS) return send(ws, { type: 'error', text: 'All mic spots are taken.' });
    member.onStage = true;
    member.hand = member.invited = false;
    sendRoster(room);
    send(ws, { type: 'onStage' });
  },

  leaveMic(ws) {
    const { room, member } = ws;
    if (!room) return;
    member.onStage = member.invited = false;
    sendRoster(room);
  },

  hand(ws) {
    const { room, member } = ws;
    if (!room || member.onStage) return;
    member.hand = !member.hand;
    sendRoster(room);
  },

  // Owner-only controls
  invite: ownerAction((room, target) => {
    if (target.onStage) return;
    target.invited = true;
    target.hand = false;
    send(target.ws, { type: 'invited' });
  }),
  unmic: ownerAction((room, target) => {
    target.onStage = target.invited = false;
    send(target.ws, { type: 'offStage' });
  }),
  kick: ownerAction((room, target) => {
    room.banned.add(target.clientId);
    send(target.ws, { type: 'gone', text: 'The owner removed you from this room.' });
    leave(target.ws);
  }),

  // WebRTC handshake relay. dir "pub" = from the person sending media.
  signal(ws, msg) {
    const { room, member } = ws;
    const target = room?.members.get(msg.to);
    if (!target) return;
    const dir = msg.dir === 'pub' ? 'pub' : 'sub';
    if (dir === 'pub' && !member.onStage) return;
    send(target.ws, { type: 'signal', from: member.id, dir, cid: msg.cid, data: msg.data });
  },
};

function startCall(ws) {
  if (rooms.size >= MAX_ROOMS) return void send(ws, { type: 'error', text: 'Too many rooms right now. Try again later.' });
  if (Date.now() - (ws.lastCreate || 0) < 5000) return void send(ws, { type: 'error', text: 'Wait a few seconds before starting another call.' });
  ws.lastCreate = Date.now();
  const room = makeRoom(newId(12), 'Private call', false, null);
  room.call = true;
  expireIfEmpty(room);
  return room;
}

function ownerAction(fn) {
  return (ws, msg) => {
    const { room, member } = ws;
    if (!room || !member.owner) return;
    const target = room.members.get(msg.id);
    if (!target || target === member) return;
    fn(room, target);
    sendRoster(room);
  };
}

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    if (msg && Object.hasOwn(handlers, msg.type)) handlers[msg.type](ws, msg);
  });
  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(PORT, () => console.log(`Open Mic running on http://localhost:${PORT}`));
