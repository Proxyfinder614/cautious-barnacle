const http = require('http');
const fs = require('fs');
const path = require('path');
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
  room.members.forEach(m => { if (!blocked(m.uid, entry.uid)) send(m.ws, { type: 'chat', ...entry }); });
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
    post(room, { id: messageId, from: member.id, uid: member.uid, username: db.user.get(member.uid)?.username, name: member.name, text: '', at: Date.now(), file: { id, name, type, size } });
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

// ---------- Accounts, profiles, discovery, messages ----------
const GENDERS = ['Male', 'Female', 'Transgender', 'Nonbinary', 'Other'];
const ORIENTATIONS = ['Straight', 'Gay', 'Lesbian', 'Bisexual', 'Pansexual', 'Asexual', 'Queer', 'Other'];
const VIS = ['everyone', 'friends', 'me'];
const db = { user: new Map(), session: new Map(), dm: new Map(), report: new Map() };
const byName = new Map();
const DATA_FILE = path.join(process.env.DATA_DIR || __dirname, 'openmic-data.json');
let pool = null, writing = Promise.resolve(), fileTimer = null;

async function loadData() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require('pg');
    pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 3 });
    pool.on('error', e => console.error('Database:', e.message));
    await pool.query('CREATE TABLE IF NOT EXISTS openmic_kv (k text PRIMARY KEY, v jsonb NOT NULL)');
    for (const { k, v } of (await pool.query('SELECT k, v FROM openmic_kv')).rows) {
      const i = k.indexOf(':');
      db[k.slice(0, i)]?.set(k.slice(i + 1), v);
    }
  } else {
    try {
      const saved = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      for (const kind in db) db[kind] = new Map(saved[kind] || []);
    } catch (e) { if (e.code !== 'ENOENT') throw e; }   // never overwrite a file we couldn't read
    console.warn('No DATABASE_URL: accounts are saved to a local file, which free hosts erase on redeploy.');
  }
  db.user.forEach(u => byName.set(u.username, u));
}
function writeFile() {
  clearTimeout(fileTimer);
  fileTimer = null;
  const data = JSON.stringify(Object.fromEntries(Object.entries(db).map(([k, m]) => [k, [...m]])));
  fs.writeFileSync(DATA_FILE + '.tmp', data, { mode: 0o600 });
  fs.renameSync(DATA_FILE + '.tmp', DATA_FILE);
}
// save (or, with no value, delete) one record
function save(kind, key, value) {
  if (value === undefined) db[kind].delete(key); else db[kind].set(key, value);
  if (!pool) return void (fileTimer ||= setTimeout(writeFile, 300));
  const k = kind + ':' + key, json = value === undefined ? null : JSON.stringify(value);
  writing = writing.then(() => json === null
    ? pool.query('DELETE FROM openmic_kv WHERE k = $1', [k])
    : pool.query('INSERT INTO openmic_kv (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = $2', [k, json]))
    .catch(e => console.error('Save failed:', e.message));
}
for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, async () => {
  if (fileTimer) writeFile();
  await writing;
  process.exit(0);
});

// ---------- helpers ----------
const cut = (s, n) => Array.from(s).slice(0, n).join('');
const line = (s, n) => cut(clean(s, 4000), n);
const multiline = (s, n) => cut(String(s ?? '').replace(/\r/g, '').replace(/[\u0000-\u0009\u000b-\u001f\u007f\u202a-\u202e\u2066-\u2069]/g, '').replace(/\n{3,}/g, '\n\n').trim(), n);
const pick = (list, allowed) => Array.isArray(list) ? allowed.filter(x => list.includes(x)) : [];
const tagList = list => [...new Set((Array.isArray(list) ? list : []).map(t => line(t, 24).replace(/^#/, '')).filter(Boolean))].slice(0, 12);
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const scrypt = require('util').promisify(crypto.scrypt);
const hashPassword = async (password, salt) => (await scrypt(password, salt, 64)).toString('hex');
const same = (a, b) => crypto.timingSafeEqual(Buffer.from(sha(a)), Buffer.from(sha(b)));

const blocked = (a, b) => !!(a && b && (db.user.get(a)?.blocked.includes(b) || db.user.get(b)?.blocked.includes(a)));
const friends = (a, b) => !!(a.follows.includes(b.id) && b.follows.includes(a.id));
const canSee = (owner, viewer, field) => owner.id === viewer.id || owner.vis[field] === 'everyone' || (owner.vis[field] === 'friends' && friends(owner, viewer));
const socketsOf = id => [...wss.clients].filter(ws => ws.uid === id);
const isOnline = id => socketsOf(id).length > 0;

function userFromToken(token) {
  const s = token && db.session.get(sha(String(token)));
  if (!s || Date.now() - s.at > 30 * 864e5) return null;
  const u = db.user.get(s.uid);
  return u && !u.suspended ? u : null;
}
function startSession(u) {
  const token = crypto.randomBytes(32).toString('base64url');
  save('session', sha(token), { uid: u.id, at: Date.now() });
  return token;
}
function touch(u) {
  if (Date.now() - u.lastActive > 60000) { u.lastActive = Date.now(); save('user', u.id, u); }
}

// What `viewer` is allowed to know about `u`
function profileFor(u, viewer) {
  const p = { username: u.username, displayName: u.displayName, avatar: u.avatar, accent: u.accent, self: u.id === viewer.id,
    following: viewer.follows.includes(u.id), followsYou: u.follows.includes(viewer.id), isBlocked: viewer.blocked.includes(u.id),
    canMessage: u.id !== viewer.id && !blocked(u.id, viewer.id) && (u.allowDm === 'everyone' || (u.allowDm === 'friends' && friends(u, viewer))) };
  if (canSee(u, viewer, 'bio')) p.bio = u.bio;
  if (canSee(u, viewer, 'gender')) { p.gender = u.gender; p.genderOther = u.genderOther; }
  if (canSee(u, viewer, 'orientation')) { p.orientation = u.orientation; p.orientationOther = u.orientationOther; }
  if (canSee(u, viewer, 'interests')) { p.interests = u.interests; p.tags = u.tags; }
  if (canSee(u, viewer, 'status')) { p.online = isOnline(u.id); p.lastActive = u.lastActive; }
  return p;
}
const myAccount = u => ({ ...profileFor(u, u), vis: u.vis, listed: u.listed, filterGender: u.filterGender,
  filterOrientation: u.filterOrientation, allowDm: u.allowDm, prefs: u.prefs });

function discover(viewer, q) {
  const list = k => (q.get(k) || '').split(',').filter(Boolean);
  const text = line(q.get('q'), 30).toLowerCase().replace(/^@/, '');
  const genders = list('gender'), orientations = list('orientation');
  const interest = line(q.get('interest'), 24).toLowerCase();
  const words = u => [...u.interests, ...u.tags].map(t => t.toLowerCase());
  const mine = new Set(words(viewer));
  const shared = u => canSee(u, viewer, 'interests') ? words(u).filter(t => mine.has(t)).length : 0;
  const statusShown = u => canSee(u, viewer, 'status');

  const found = [...db.user.values()].filter(u =>
    u.id !== viewer.id && u.listed && !u.suspended && !blocked(u.id, viewer.id)
    && (!text || u.username.includes(text) || u.displayName.toLowerCase().includes(text))
    // identity filters only ever match people who show the field AND opted in
    && (!genders.length || (u.filterGender && canSee(u, viewer, 'gender') && u.gender.some(g => genders.includes(g))))
    && (!orientations.length || (u.filterOrientation && canSee(u, viewer, 'orientation') && u.orientation.some(o => orientations.includes(o))))
    && (!interest || (canSee(u, viewer, 'interests') && words(u).some(t => t.includes(interest))))
    && (!q.get('online') || (statusShown(u) && isOnline(u.id)))
    && (!q.get('recent') || (statusShown(u) && Date.now() - u.lastActive < 864e5))
    && (!q.get('following') || viewer.follows.includes(u.id)));

  const active = u => statusShown(u) ? (isOnline(u.id) ? Date.now() : u.lastActive) : 0;
  const sort = q.get('sort');
  found.sort(sort === 'new' ? (a, b) => b.created - a.created
    : sort === 'shared' ? (a, b) => shared(b) - shared(a) || active(b) - active(a)
    : (a, b) => active(b) - active(a) || b.created - a.created);
  const page = Math.max(0, parseInt(q.get('page'), 10) || 0);
  return { total: found.length, more: found.length > (page + 1) * 24, people: found.slice(page * 24, (page + 1) * 24).map(u => profileFor(u, viewer)) };
}

// ---------- direct messages ----------
const dmKey = (a, b) => [a, b].sort().join('~');
function inbox(u) {
  const out = [];
  for (const [key, msgs] of db.dm) {
    const ids = key.split('~');
    if (!ids.includes(u.id) || !msgs.list.length) continue;
    const other = db.user.get(ids.find(i => i !== u.id));
    if (!other || blocked(u.id, other.id)) continue;
    const last = msgs.list.at(-1);
    out.push({ username: other.username, displayName: other.displayName, avatar: other.avatar, last: last.text, at: last.at,
      unread: msgs.list.filter(m => m.from !== u.id && m.at > (msgs.read[u.id] || 0)).length });
  }
  return out.sort((a, b) => b.at - a.at);
}

// ---------- rate limits ----------
const hits = new Map();
function tooMany(key, max, ms) {
  const now = Date.now();
  let h = hits.get(key);
  if (!h || now > h.reset) hits.set(key, h = { n: 0, reset: now + ms });
  return ++h.n > max;
}
setInterval(() => hits.forEach((h, k) => Date.now() > h.reset && hits.delete(k)), 60000).unref();

// ---------- API ----------
class Fail extends Error { constructor(code, text) { super(text); this.code = code; } }
const fail = (code, text) => { throw new Fail(code, text); };

function readJson(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', c => {
      if ((size += c.length) > 200000) return reject(new Fail(413, 'That is too large.'));
      chunks.push(c);
    });
    req.on('end', () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString() || '{}') || {}); } catch { reject(new Fail(400, 'Bad request.')); }
    });
    req.on('error', reject);
  });
}

async function handleApi(req, url) {
  const [, , a, b, c] = url.pathname.split('/');
  const method = req.method;
  const body = method === 'GET' ? {} : await readJson(req);
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',')[0];

  if (a === 'signup' && method === 'POST') {
    if (tooMany('signup:' + ip, 10, 3600000)) fail(429, 'Too many new accounts from here. Try later.');
    const username = String(body.username || '').trim().toLowerCase();
    if (!/^[a-z0-9_]{3,20}$/.test(username)) fail(400, 'Username: 3–20 letters, numbers or underscores.');
    const password = String(body.password || '');
    if (password.length < 8 || password.length > 100) fail(400, 'Password must be 8–100 characters.');
    const born = new Date(body.birthdate), limit = new Date();
    limit.setFullYear(limit.getFullYear() - 18);
    if (!(born.getFullYear() > 1900)) fail(400, 'Enter your date of birth.');
    if (born > limit) fail(403, 'You must be 18 or older to make an account.');
    const salt = crypto.randomBytes(16).toString('hex');
    const hash = await hashPassword(password, salt);
    if (byName.has(username)) fail(409, 'That username is taken.');
    const u = { id: newId(9), username, salt, hash, displayName: line(body.displayName, 30) || username, bio: '', avatar: '', accent: '#ffb545',
      gender: [], genderOther: '', orientation: [], orientationOther: '', interests: [], tags: [],
      vis: { bio: 'everyone', gender: 'me', orientation: 'me', interests: 'everyone', status: 'everyone' },
      listed: false, filterGender: false, filterOrientation: false, allowDm: 'everyone',
      follows: [], blocked: [], prefs: {}, created: Date.now(), lastActive: Date.now() };
    byName.set(username, u);
    save('user', u.id, u);
    return { token: startSession(u) };
  }
  if (a === 'login' && method === 'POST') {
    const username = String(body.username || '').trim().toLowerCase().slice(0, 20);
    if (tooMany('login:' + ip, 40, 600000) || tooMany('login:' + ip + username, 8, 600000)) fail(429, 'Too many tries. Wait 10 minutes.');
    const u = byName.get(username);
    const hash = await hashPassword(String(body.password || '').slice(0, 100), u?.salt || 'none');
    if (!u || !same(hash, u.hash)) fail(401, 'Wrong username or password.');
    if (u.suspended) fail(403, 'This account is suspended.');
    return { token: startSession(u) };
  }

  if (a === 'admin') {
    const key = process.env.ADMIN_KEY;
    if (tooMany('admin:' + ip, 60, 600000)) fail(429, 'Too many tries.');
    if (!key || !same(String(req.headers['x-admin-key'] || ''), key)) fail(403, 'Wrong admin key.');
    if (b === 'reports' && method === 'GET') return { reports: [...db.report.values()].sort((x, y) => y.at - x.at) };
    if (b === 'dismiss') { save('report', String(body.id)); return {}; }
    if (b === 'suspend') {
      const u = byName.get(String(body.username)) || fail(404, 'No such user.');
      u.suspended = !!body.on;
      save('user', u.id, u);
      if (u.suspended) socketsOf(u.id).forEach(ws => ws.close());
      return {};
    }
    fail(404, 'Not found.');
  }

  const token = req.headers.authorization?.replace(/^Bearer /, '');
  const me = userFromToken(token) || fail(401, 'Sign in to continue.');
  touch(me);

  if (a === 'logout') { save('session', sha(token)); return {}; }
  if (a === 'me' && method === 'GET') return myAccount(me);
  if (a === 'me' && method === 'PUT') {
    const avatar = String(body.avatar || '');
    if (avatar && !(avatar.length < 150000 && /^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+/=]+$/.test(avatar))) fail(400, 'That picture could not be used.');
    Object.assign(me, {
      displayName: line(body.displayName, 30) || me.username, bio: multiline(body.bio, 300), avatar,
      accent: /^#[0-9a-f]{6}$/i.test(body.accent) ? body.accent : me.accent,
      gender: pick(body.gender, GENDERS), genderOther: line(body.genderOther, 30),
      orientation: pick(body.orientation, ORIENTATIONS), orientationOther: line(body.orientationOther, 30),
      interests: tagList(body.interests), tags: tagList(body.tags),
      listed: !!body.listed, filterGender: !!body.filterGender, filterOrientation: !!body.filterOrientation,
      allowDm: ['everyone', 'friends', 'nobody'].includes(body.allowDm) ? body.allowDm : me.allowDm,
    });
    for (const f in me.vis) if (VIS.includes(body.vis?.[f])) me.vis[f] = body.vis[f];
    save('user', me.id, me);
    return myAccount(me);
  }
  if (a === 'prefs' && method === 'PUT') {
    me.prefs = { gender: pick(body.gender, GENDERS), orientation: pick(body.orientation, ORIENTATIONS), interest: line(body.interest, 24),
      online: !!body.online, recent: !!body.recent, following: !!body.following, compact: !!body.compact,
      sort: ['active', 'new', 'shared'].includes(body.sort) ? body.sort : 'active' };
    save('user', me.id, me);
    return {};
  }
  if (a === 'account' && method === 'DELETE') {
    if (tooMany('delete:' + me.id, 8, 600000)) fail(429, 'Too many tries.');
    if (!same(await hashPassword(String(body.password || '').slice(0, 100), me.salt), me.hash)) fail(403, 'Wrong password.');
    byName.delete(me.username);
    save('user', me.id);
    for (const [k, s] of db.session) if (s.uid === me.id) save('session', k);
    for (const k of db.dm.keys()) if (k.split('~').includes(me.id)) save('dm', k);
    for (const u of db.user.values()) if (u.follows.includes(me.id) || u.blocked.includes(me.id)) {
      u.follows = u.follows.filter(i => i !== me.id);
      u.blocked = u.blocked.filter(i => i !== me.id);
      save('user', u.id, u);
    }
    return {};
  }
  if (a === 'blocked') return { people: me.blocked.map(i => db.user.get(i)).filter(Boolean).map(u => ({ username: u.username, displayName: u.displayName })) };
  if (a === 'discover') return discover(me, url.searchParams);
  if (a === 'dms' && !b) return { chats: inbox(me) };

  const other = byName.get(String(b || ''));
  // someone who blocked you looks the same as someone who doesn't exist
  if (!other || other.suspended || other.blocked.includes(me.id)) fail(404, 'That profile is not available.');

  if (a === 'users' && method === 'GET') return profileFor(other, me);
  if (a === 'users' && method === 'POST' && other !== me) {
    if (c === 'follow') {
      if (body.on && blocked(me.id, other.id)) fail(403, 'Unblock this person first.');
      me.follows = me.follows.filter(i => i !== other.id);
      if (body.on) me.follows.push(other.id);
    } else if (c === 'block') {
      me.blocked = me.blocked.filter(i => i !== other.id);
      if (body.on) {
        me.blocked.push(other.id);
        me.follows = me.follows.filter(i => i !== other.id);
        other.follows = other.follows.filter(i => i !== me.id);
        save('user', other.id, other);
      }
      rooms.forEach(room => { if ([...room.members.values()].some(m => m.uid === me.id)) sendRoster(room); });
    } else if (c === 'report') {
      if (tooMany('report:' + me.id, 10, 3600000)) fail(429, 'Too many reports. Try later.');
      const id = newId(9);
      save('report', id, { id, by: me.username, about: other.username, reason: line(body.reason, 40), details: multiline(body.details, 500),
        profile: { displayName: other.displayName, bio: other.bio },
        messages: (db.dm.get(dmKey(me.id, other.id))?.list || []).slice(-10).map(m => ({ from: m.from === me.id ? me.username : other.username, text: m.text })),
        at: Date.now() });
      return {};
    } else fail(404, 'Not found.');
    save('user', me.id, me);
    return profileFor(other, me);
  }
  if (a === 'dms' && other !== me) {
    if (blocked(me.id, other.id)) fail(403, 'You blocked this person.');
    const key = dmKey(me.id, other.id);
    const chat = db.dm.get(key) || { list: [], read: {} };
    if (method === 'POST') {
      if (!profileFor(other, me).canMessage) fail(403, 'This person is not accepting messages from you.');
      if (tooMany('dm:' + me.id, 20, 30000)) fail(429, 'Slow down a little.');
      const text = multiline(body.text, 1000) || fail(400, 'Write a message first.');
      chat.list.push({ from: me.id, text, at: Date.now() });
      chat.list = chat.list.slice(-200);
      chat.read[me.id] = Date.now();
      save('dm', key, chat);
      socketsOf(other.id).forEach(ws => send(ws, { type: 'dm', username: me.username, name: me.displayName }));
      socketsOf(me.id).forEach(ws => send(ws, { type: 'dm', username: other.username, mine: true }));
      return {};
    }
    if (chat.list.length) { chat.read[me.id] = Date.now(); save('dm', key, chat); }
    return { person: profileFor(other, me), messages: chat.list.map(m => ({ mine: m.from === me.id, text: m.text, at: m.at })) };
  }
  fail(404, 'Not found.');
}

async function api(req, res) {
  let code = 200, out;
  try { out = await handleApi(req, new URL(req.url, 'http://x')); }
  catch (e) {
    code = e.code >= 400 ? e.code : 500;
    if (code === 500) console.error(e);
    out = { error: code === 500 ? 'Something went wrong.' : e.message };
  }
  res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' });
  res.end(JSON.stringify(out));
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
    <nav>
      <a href="/" data-link>Rooms</a>
      <a href="/discover" data-link>Discover</a>
      <button id="messagesBtn" class="ghost" hidden>Messages <span id="unread" hidden></span></button>
      <a href="/me" data-link id="meLink" hidden>My profile</a>
      <button id="signInBtn" class="ghost">Sign in</button>
      <button id="nameBtn" class="ghost">Set name</button>
    </nav>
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

  <main id="discover" hidden></main>
  <main id="me" hidden></main>
  <main id="admin" hidden></main>

  <dialog id="profileDialog"><button class="close ghost" aria-label="Close">✕</button><div></div></dialog>
  <dialog id="messagesDialog"><button class="close ghost" aria-label="Close">✕</button><div></div></dialog>
  <dialog id="authDialog"><button class="close ghost" aria-label="Close">✕</button><div></div></dialog>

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
  <script src="/social.js"></script>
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

/* profiles, discovery, messages */
h1, h2 { overflow-wrap:anywhere; }
header { flex-wrap:wrap; gap:8px; }
nav { display:flex; gap:4px; align-items:center; flex-wrap:wrap; }
nav a { color:var(--dim); text-decoration:none; padding:8px 10px; border-bottom:2px solid transparent; }
nav a.current { color:var(--text); border-color:var(--accent); }
nav button { border-color:transparent; }
#unread, .badge { background:var(--accent); color:#1b1300; border-radius:99px; padding:0 7px; font-size:12px; font-weight:700; }
select, textarea { font:inherit; color:var(--text); background:var(--bg); border:1px solid var(--line); border-radius:10px; padding:9px 12px; width:100%; }
textarea { resize:vertical; }
input[type=color] { width:64px; height:40px; padding:4px; }
.field { display:grid; gap:5px; } .field > span { color:var(--dim); font-size:13px; }
.check { display:flex; gap:8px; align-items:center; padding:3px 0; } .check input { width:auto; margin:0; }
.checks { display:flex; flex-wrap:wrap; gap:2px 18px; }
.stack { display:grid; gap:10px; align-content:start; }
.hint { color:var(--dim); font-size:13px; margin:4px 0; }
.online { color:#6fdc8c !important; }
.pfp { width:48px; height:48px; border-radius:50%; object-fit:cover; flex:none; display:grid; place-items:center; color:#1b1300; font-weight:800; font-size:20px; }
.pfp.large { width:88px; height:88px; font-size:36px; }
.chips { display:flex; flex-wrap:wrap; gap:6px; }
.chips span { border:1px solid var(--line); border-radius:99px; padding:2px 10px; font-size:13px; overflow-wrap:anywhere; }
.chips.identity span { color:var(--dim); }
.namelink { background:none; border:0; padding:0; font-weight:600; text-align:left; }
.namelink:hover { text-decoration:underline; }
#messages .namelink { color:var(--accent); margin-right:6px; font-size:inherit; }
#people .namelink { font-size:inherit; padding:0; } #people em { font-style:normal; }
.tile .tag { position:absolute; left:8px; bottom:8px; z-index:1; background:#000a; border:0; padding:2px 8px; border-radius:6px; font-size:13px; font-weight:700; }
#discover, #me, #admin { max-width:1120px; margin:0 auto; padding:24px 20px 48px; }
#me, #admin { max-width:680px; }
.pagehead { display:flex; justify-content:space-between; align-items:center; gap:12px; flex-wrap:wrap; margin-bottom:18px; }
.pagehead h1 { font-size:30px; margin:0; } .pagehead input { max-width:340px; }
.notice { border-left:3px solid var(--accent); padding:4px 12px; }
.discoverlayout { display:grid; grid-template-columns:240px minmax(0,1fr); gap:24px; align-items:start; }
.filters summary { cursor:pointer; font-weight:700; }
.filters .checks { display:block; }
.filters > button { width:100%; margin-top:8px; }
.cards { display:grid; grid-template-columns:repeat(auto-fill,minmax(240px,1fr)); gap:14px; }
.person { background:var(--card); border:1px solid var(--line); border-radius:14px; padding:16px; display:flex; flex-direction:column; gap:10px; cursor:pointer; min-width:0; }
.person:hover { border-color:#534a78; }
.persontop { display:flex; gap:12px; align-items:center; } .persontop div { min-width:0; overflow-wrap:anywhere; }
.persontop small { display:block; color:var(--dim); }
.person .bio { margin:0; display:-webkit-box; -webkit-line-clamp:3; -webkit-box-orient:vertical; overflow:hidden; overflow-wrap:anywhere; }
.person .actions { margin-top:auto; }
.cards.compact { grid-template-columns:repeat(auto-fill,minmax(190px,1fr)); }
.cards.compact .bio, .cards.compact .chips { display:none; }
.more { margin:18px auto 0; display:block; }
.editor { display:grid; gap:16px; } .editor h3 { margin:6px 0 0; }
#me .card { margin-bottom:0; } #me > .card { margin-top:16px; } #me > .actions { margin-top:20px; }
.picture { display:flex; gap:16px; align-items:center; flex-wrap:wrap; }
.blockedrow { display:flex; justify-content:space-between; gap:10px; align-items:center; }
.empty { text-align:center; padding:60px 0; } .empty button { margin:4px; }
#admin .card { margin-top:12px; }
#profileDialog, #messagesDialog, #authDialog { width:min(460px,94vw); max-height:90vh; padding:20px; }
dialog .close { position:absolute; top:8px; right:8px; border:0; z-index:2; background:var(--card); padding:4px 10px; }
.cover { height:72px; margin:-20px -20px 0; }
.profilehead { display:flex; gap:14px; align-items:flex-end; margin-top:-32px; }
.profilehead .pfp { border:4px solid var(--card); }
.profilehead h2 { margin:38px 0 0; } .profilehead p { margin:0; }
.status { font-size:13px; color:var(--dim); }
#profileDialog .actions { margin:14px 0; }
#profileDialog .bio { white-space:pre-wrap; overflow-wrap:anywhere; }
.row strong { display:inline-block; min-width:100px; color:var(--dim); font-weight:600; }
.chatrow { display:flex; gap:12px; align-items:center; width:100%; text-align:left; margin-top:8px; }
.chatrow div { flex:1; min-width:0; } .chatrow small { display:block; color:var(--dim); white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.threadhead { display:flex; gap:10px; align-items:center; margin-bottom:10px; }
.thread { height:min(360px,50vh); overflow:auto; background:var(--bg); border-radius:10px; padding:10px; display:flex; flex-direction:column; gap:6px; margin-bottom:8px; }
.thread p { margin:0; background:var(--card); border-radius:12px; padding:6px 12px; max-width:80%; align-self:flex-start; white-space:pre-wrap; overflow-wrap:anywhere; }
.thread p.mine { align-self:flex-end; background:var(--accent); color:#1b1300; }
.send { display:flex; gap:8px; } .send input { min-width:0; }
@media (max-width:800px) { .discoverlayout { grid-template-columns:1fr; gap:14px; } }
`,
'social.js': `// Profiles, discovery and messages. Shares helpers ($, el, button, toast, store) with app.js.
const GENDERS = ['Male', 'Female', 'Transgender', 'Nonbinary', 'Other'];
const ORIENTATIONS = ['Straight', 'Gay', 'Lesbian', 'Bisexual', 'Pansexual', 'Asexual', 'Queer', 'Other'];
let openChat = null;

async function call(path, method = 'GET', body, headers = {}) {
  if (authToken()) headers.Authorization = 'Bearer ' + authToken();
  const res = await fetch('/api/' + path, { method, headers, body: body && JSON.stringify(body) });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || 'Something went wrong.');
  return data;
}
const attempt = fn => async (...args) => { try { return await fn(...args); } catch (e) { toast(e.message); } };

async function loadAccount() {
  if (!authToken()) return showAccount();
  try { account = await call('me'); myName = account.displayName; }
  catch (e) { if (/Sign in/.test(e.message)) store.set('session', ''); }
  showAccount();
}
function showAccount() {
  $('signInBtn').hidden = $('nameBtn').hidden = !!account;
  $('meLink').hidden = $('messagesBtn').hidden = !account;
}
function setUnread(n) {
  $('unread').textContent = n;
  $('unread').hidden = !n;
}

// ---------- small builders ----------
function add(parent, ...children) { parent.append(...children.filter(Boolean)); return parent; }
const box = (cls, ...children) => add(el('div', null, cls), ...children);
function field(label, control) { return add(el('label', null, 'field'), el('span', label), control); }
function input(type, value = '', props = {}) {
  const i = el(type === 'textarea' ? 'textarea' : 'input');
  if (type !== 'textarea') i.type = type;
  i.value = value;
  return Object.assign(i, props);
}
function check(label, checked) {
  const i = input('checkbox');
  i.checked = !!checked;
  return { input: i, node: add(el('label', null, 'check'), i, el('span', label)) };
}
function select(options, value) {
  const s = el('select');
  options.forEach(([v, text]) => s.append(Object.assign(el('option', text), { value: v })));
  s.value = value;
  return s;
}
function checks(options, chosen = []) {
  const items = options.map(o => [o, check(o, chosen.includes(o))]);
  return { node: box('checks', ...items.map(i => i[1].node)), get: () => items.filter(i => i[1].input.checked).map(i => i[0]) };
}
function avatar(p, size = '') {
  if (p.avatar) return Object.assign(el('img', null, 'pfp ' + size), { src: p.avatar, alt: '' });
  const s = el('span', p.displayName.slice(0, 1).toUpperCase(), 'pfp ' + size);
  s.style.background = p.accent || '#ffb545';
  return s;
}
function statusText(p) {
  if (p.online) return 'Online';
  if (!p.lastActive) return '';
  const mins = Math.round((Date.now() - p.lastActive) / 60000);
  if (mins < 60) return \`Active \${Math.max(1, mins)} min ago\`;
  if (mins < 1440) return \`Active \${Math.round(mins / 60)} hr ago\`;
  if (mins < 43200) return \`Active \${Math.round(mins / 1440)} days ago\`;
  return 'Not active lately';
}
const identity = (list = [], other) => list.map(x => (x === 'Other' && other ? other : x));
const chips = (list, cls = '') => list?.length ? box('chips ' + cls, ...list.map(t => el('span', t))) : null;

function modal(id, ...children) {
  const d = $(id);
  d.querySelector('div').replaceChildren(...children.filter(Boolean));
  if (!d.open) d.showModal();
}
const closeModals = () => document.querySelectorAll('#profileDialog[open], #messagesDialog[open], #authDialog[open]').forEach(d => d.close());

// ---------- sign in / sign up ----------
function openAuth(signup = false) {
  const user = input('text', '', { required: true, maxLength: 20, autocomplete: 'username' });
  const pass = input('password', '', { required: true, minLength: signup ? 8 : 1, maxLength: 100, autocomplete: signup ? 'new-password' : 'current-password' });
  const name = input('text', '', { maxLength: 30 });
  const born = input('date', '', { required: signup });
  const form = add(el('form', null, 'stack'),
    el('h2', signup ? 'Create your account' : 'Sign in'),
    field('Username', user), signup && field('Display name', name), field('Password', pass),
    signup && field('Date of birth (18+ only, not saved)', born),
    signup && el('p', 'There is no password reset yet, so keep your password somewhere safe.', 'hint'),
    el('button', signup ? 'Create account' : 'Sign in', 'primary'),
    Object.assign(button(signup ? 'I already have an account' : 'Create an account', () => openAuth(!signup), 'ghost'), { type: 'button' }));
  form.onsubmit = attempt(async e => {
    e.preventDefault();
    const { token } = await call(signup ? 'signup' : 'login', 'POST', { username: user.value, password: pass.value, displayName: name.value, birthdate: born.value });
    store.set('session', token);
    if (signup && !roomIdFromUrl()) history.replaceState(null, '', '/me');
    location.reload();
  });
  modal('authDialog', form);
}

// ---------- viewing a profile ----------
const openProfile = attempt(async username => {
  if (!account) return openAuth();
  showProfile(await call('users/' + username));
});

function showProfile(p) {
  const cover = box('cover');
  cover.style.background = p.accent;
  const act = (action, on) => attempt(async () => {
    showProfile(await call(\`users/\${p.username}/\${action}\`, 'POST', { on }));
    if (action === 'block') { toast(on ? 'Blocked.' : 'Unblocked.'); if (on) hideMessagesFrom(p.username); }
    if (!$('discover').hidden) loadPeople();
  });
  const actions = p.self
    ? box('actions', button('Edit profile', () => { closeModals(); go('/me'); }, 'primary'))
    : box('actions',
      p.canMessage && button('Message', () => openConversation(p.username), 'primary'),
      !p.isBlocked && button(p.following ? 'Unfollow' : 'Follow', act('follow', !p.following)),
      button(p.isBlocked ? 'Unblock' : 'Block', () => {
        if (p.isBlocked || confirm(\`Block \${p.displayName}? You won't see each other's messages or video.\`)) act('block', !p.isBlocked)();
      }, 'ghost'),
      button('Report', () => reportForm(p), 'ghost danger'));
  const row = (label, value) => value?.length ? add(el('p', null, 'row'), el('strong', label), el('span', value.join(', '))) : null;
  modal('profileDialog', cover,
    box('profilehead', avatar(p, 'large'),
      box('', el('h2', p.displayName), el('p', '@' + p.username + (p.followsYou ? (p.following ? ' · friends' : ' · follows you') : ''), 'hint'),
        statusText(p) && el('p', statusText(p), p.online ? 'status online' : 'status'))),
    actions,
    p.bio && el('p', p.bio, 'bio'),
    row('Gender', identity(p.gender, p.genderOther)),
    row('Orientation', identity(p.orientation, p.orientationOther)),
    p.interests?.length ? el('h3', 'Interests & hobbies') : null, chips(p.interests),
    p.tags?.length ? el('h3', 'Tags') : null, chips(p.tags?.map(t => '#' + t)));
}

function reportForm(p) {
  const reason = select(['Harassment or bullying', 'Seems under 18', 'Sexual or explicit content', 'Hate speech', 'Fake or impersonation', 'Spam or scam', 'Something else'].map(r => [r, r]), 'Harassment or bullying');
  const details = input('textarea', '', { maxLength: 500, rows: 4 });
  const form = add(el('form', null, 'stack'), el('h2', \`Report \${p.displayName}\`), field('Reason', reason), field('What happened?', details),
    el('p', 'Your last few private messages with this person are included with the report.', 'hint'),
    el('button', 'Send report', 'primary'), Object.assign(button('Cancel', () => showProfile(p)), { type: 'button' }));
  form.onsubmit = attempt(async e => {
    e.preventDefault();
    await call(\`users/\${p.username}/report\`, 'POST', { reason: reason.value, details: details.value });
    showProfile(p);
    toast('Report sent. You can also block this person.');
  });
  modal('profileDialog', form);
}
function hideMessagesFrom(username) {
  document.querySelectorAll(\`#messages p[data-user="\${CSS.escape(username)}"]\`).forEach(p => p.remove());
}

// ---------- private messages ----------
const openInbox = attempt(async () => {
  openChat = null;
  const { chats } = await call('dms');
  setUnread(chats.reduce((n, c) => n + c.unread, 0));
  modal('messagesDialog', el('h2', 'Messages'),
    !chats.length && el('p', 'No messages yet. Find someone on Discover and say hello.', 'hint'),
    ...chats.map(c => {
      const row = button('', () => openConversation(c.username), 'chatrow');
      return add(row, avatar(c), box('', el('strong', c.displayName), el('small', c.last)), c.unread ? el('b', c.unread, 'badge') : null);
    }));
});

const openConversation = attempt(async username => {
  if ($('profileDialog').open) $('profileDialog').close();
  const { person, messages } = await call('dms/' + username);
  openChat = username;
  const list = box('thread', ...messages.map(m => el('p', m.text, m.mine ? 'mine' : '')));
  const text = input('text', '', { maxLength: 1000, placeholder: 'Write a message…', autocomplete: 'off', disabled: !person.canMessage });
  const form = add(el('form', null, 'send'), text, el('button', 'Send', 'primary'));
  form.onsubmit = attempt(async e => {
    e.preventDefault();
    const value = text.value.trim();
    if (!value) return;
    text.value = '';
    try { await call('dms/' + username, 'POST', { text: value }); }
    catch (err) { text.value = value; throw err; }
  });
  const draft = $('messagesDialog').querySelector('.send input');
  if (draft && draft.dataset.to === username) text.value = draft.value;
  text.dataset.to = username;
  modal('messagesDialog',
    box('threadhead', button('←', openInbox, 'ghost'), button(person.displayName, () => openProfile(username), 'namelink')),
    list, person.canMessage ? form : el('p', 'This person is not accepting messages from you.', 'hint'));
  list.scrollTop = list.scrollHeight;
  text.focus();
  call('dms').then(r => setUnread(r.chats.reduce((n, c) => n + c.unread, 0))).catch(() => {});
});

async function onDm(m) {
  if ($('messagesDialog').open && openChat === m.username) return openConversation(m.username);
  if (m.mine) return;
  toast(\`New message from \${m.name}\`);
  try { const { chats } = await call('dms'); setUnread(chats.reduce((n, c) => n + c.unread, 0)); } catch {}
}

// ---------- pages ----------
function showOnly(id) {
  ['lobby', 'room', 'discover', 'me', 'admin'].forEach(m => ($(m).hidden = m !== id));
  document.querySelectorAll('nav a').forEach(a => a.classList.toggle('current', a.getAttribute('href') === location.pathname));
}
function showPage() {
  closeModals();
  const path = location.pathname;
  if (path === '/discover') return renderDiscover();
  if (path === '/me') return renderEditor();
  if (path === '/admin') return renderAdmin();
  if (path.startsWith('/u/')) { renderDiscover(); return openProfile(path.slice(3)); }
  showLobby();
}
function signInPrompt(page, title, text) {
  page.replaceChildren(box('empty', el('h1', title), el('p', text), button('Create an account', () => openAuth(true), 'primary'), button('Sign in', () => openAuth())));
}

// ---------- discovery ----------
let filters, searchText = '', pageNo = 0, request = 0;

function renderDiscover() {
  showOnly('discover');
  const page = $('discover');
  if (!account) return signInPrompt(page, 'Discover people', 'Sign in to browse profiles and find people who share your interests.');
  filters = { gender: [], orientation: [], interest: '', sort: 'active', ...account.prefs };

  const search = input('search', searchText, { placeholder: 'Search by name or @username', id: 'search' });
  const gender = checks(GENDERS, filters.gender), orientation = checks(ORIENTATIONS, filters.orientation);
  const interest = input('text', filters.interest, { placeholder: 'e.g. music', maxLength: 24, id: 'interestFilter' });
  const online = check('Online now', filters.online), recent = check('Active in the last day', filters.recent);
  const following = check('People I follow', filters.following), compact = check('Compact cards', filters.compact);
  const sort = select([['active', 'Recently active'], ['shared', 'Shared interests'], ['new', 'Newest']], filters.sort);

  const read = () => (filters = { gender: gender.get(), orientation: orientation.get(), interest: interest.value.trim(),
    online: online.input.checked, recent: recent.input.checked, following: following.input.checked, compact: compact.input.checked, sort: sort.value });
  let timer;
  const refresh = () => { clearTimeout(timer); timer = setTimeout(() => { read(); searchText = search.value.trim(); pageNo = 0; loadPeople(); }, 250); };

  const panel = add(el('details', null, 'filters'), el('summary', 'Filters'),
    el('h3', 'Show me'), online.node, recent.node, following.node,
    el('h3', 'Interest or tag'), interest,
    el('h3', 'Gender identity'), gender.node,
    el('h3', 'Sexual orientation'), orientation.node,
    el('p', 'Identity filters only include people who chose to show that detail and be found by it.', 'hint'),
    el('h3', 'View'), field('Sort by', sort), compact.node,
    button('Save as my feed', attempt(async () => { await call('prefs', 'PUT', read()); account.prefs = filters; toast('Saved. Discover will open this way.'); }), 'primary'),
    button('Clear filters', attempt(async () => { await call('prefs', 'PUT', {}); account.prefs = {}; searchText = ''; renderDiscover(); }), 'ghost'));
  panel.open = innerWidth > 800;
  panel.oninput = search.oninput = refresh;

  page.replaceChildren();
  add(page,
    box('pagehead', el('h1', 'Discover'), search),
    !account.listed && add(el('p', null, 'notice'), el('span', 'Other people can’t find you here yet. '), button('Set up your profile', () => go('/me'))),
    box('discoverlayout', panel, box('results', el('p', '', 'hint count'), box('cards'), button('Show more', () => { pageNo++; loadPeople(true); }, 'more'))));
  pageNo = 0;
  loadPeople();
}

const loadPeople = attempt(async more => {
  const page = $('discover');
  const cards = page.querySelector('.cards');
  if (!cards) return;
  const q = new URLSearchParams({ q: searchText, interest: filters.interest, sort: filters.sort, page: pageNo });
  for (const k of ['gender', 'orientation']) if (filters[k]?.length) q.set(k, filters[k].join(','));
  for (const k of ['online', 'recent', 'following']) if (filters[k]) q.set(k, '1');
  const mine = ++request;
  const data = await call('discover?' + q);
  if (mine !== request) return;   // a newer search is on its way
  if (more !== true) cards.replaceChildren();
  cards.classList.toggle('compact', !!filters.compact);
  cards.append(...data.people.map(card));
  page.querySelector('.count').textContent = data.total ? \`\${data.total} \${data.total === 1 ? 'person' : 'people'}\` : 'No one matches yet. Try fewer filters.';
  page.querySelector('.more').hidden = !data.more;
});

function card(p) {
  const node = el('article', null, 'person');
  const top = box('persontop', avatar(p),
    box('', el('strong', p.displayName), el('small', '@' + p.username),
      statusText(p) && el('small', statusText(p), p.online ? 'online' : '')));
  const identities = [...identity(p.gender, p.genderOther), ...identity(p.orientation, p.orientationOther)];
  add(node, top, p.bio && el('p', p.bio, 'bio'), chips(identities, 'identity'), chips(p.interests?.slice(0, 5)),
    box('actions', button('View profile', () => openProfile(p.username)), p.canMessage && button('Message', () => openConversation(p.username), 'ghost')));
  node.onclick = e => { if (!e.target.closest('button')) openProfile(p.username); };
  return node;
}

// ---------- edit profile ----------
function shrinkImage(file) {
  return new Promise((resolve, reject) => {
    const img = new Image(), url = URL.createObjectURL(file);
    img.onload = () => {
      const c = Object.assign(document.createElement('canvas'), { width: 256, height: 256 });
      const side = Math.min(img.width, img.height);
      c.getContext('2d').drawImage(img, (img.width - side) / 2, (img.height - side) / 2, side, side, 0, 0, 256, 256);
      URL.revokeObjectURL(url);
      resolve(c.toDataURL('image/jpeg', 0.85));   // re-encoding also strips photo location data
    };
    img.onerror = () => { URL.revokeObjectURL(url); reject(new Error('That picture could not be opened.')); };
    img.src = url;
  });
}

const renderEditor = attempt(async () => {
  showOnly('me');
  const page = $('me');
  if (!account) return signInPrompt(page, 'Your profile', 'Sign in to set up your profile.');
  const me = account = await call('me');
  let picture = me.avatar;

  const preview = box('', avatar(me, 'large'));
  const file = input('file', '', { accept: 'image/png,image/jpeg,image/webp', id: 'avatarInput' });
  file.onchange = attempt(async () => {
    if (!file.files[0]) return;
    picture = await shrinkImage(file.files[0]);
    preview.replaceChildren(avatar({ ...me, avatar: picture }, 'large'));
  });
  const name = input('text', me.displayName, { maxLength: 30, id: 'displayName' });
  const accent = input('color', me.accent);
  const bio = input('textarea', me.bio, { maxLength: 300, rows: 4, id: 'bio', placeholder: 'Say something about yourself ✨' });
  const counter = el('small', '', 'hint');
  (bio.oninput = () => (counter.textContent = \`\${bio.value.length}/300\`))();
  const interests = input('text', me.interests.join(', '), { id: 'interests', placeholder: 'music, hiking, cooking' });
  const tags = input('text', me.tags.join(', '), { id: 'tags', placeholder: 'nightowl, catperson' });
  const gender = checks(GENDERS, me.gender), orientation = checks(ORIENTATIONS, me.orientation);
  gender.node.id = 'genderChecks'; orientation.node.id = 'orientationChecks';
  const genderOther = input('text', me.genderOther, { maxLength: 30, placeholder: 'If “Other”, in your words (optional)' });
  const orientationOther = input('text', me.orientationOther, { maxLength: 30, placeholder: 'If “Other”, in your words (optional)' });

  const who = [['everyone', 'Anyone signed in'], ['friends', 'Friends (we follow each other)'], ['me', 'Only me']];
  const vis = Object.fromEntries(Object.entries(me.vis).map(([k, v]) => [k, select(who, v)]));
  Object.entries(vis).forEach(([k, s]) => (s.id = 'vis-' + k));
  const listed = check('Show my profile on Discover', me.listed);
  const findGender = check('Let people find me with gender identity filters', me.filterGender);
  const findOrientation = check('Let people find me with orientation filters', me.filterOrientation);
  listed.input.id = 'listed'; findGender.input.id = 'findGender'; findOrientation.input.id = 'findOrientation';
  const allowDm = select([['everyone', 'Anyone signed in'], ['friends', 'Friends only'], ['nobody', 'No one']], me.allowDm);

  const section = (title, ...children) => add(el('section', null, 'card'), el('h2', title), ...children);
  const split = text => text.split(',').map(t => t.trim()).filter(Boolean);
  const form = add(el('form', null, 'editor'),
    section('About you', box('picture', preview, box('stack', field('Profile picture', file), button('Remove picture', () => { picture = ''; preview.replaceChildren(avatar({ ...me, avatar: '' }, 'large')); }, 'ghost'))),
      field('Display name', name), field('Bio', bio), counter, field('Interests & hobbies (commas between, up to 12)', interests),
      field('Personal tags', tags), field('Profile color', accent)),
    section('Identity', el('p', 'Optional, and private unless you change it below.', 'hint'),
      el('h3', 'Gender identity'), gender.node, genderOther, el('h3', 'Sexual orientation'), orientation.node, orientationOther),
    section('Privacy', field('Who sees my bio', vis.bio), field('Who sees my gender identity', vis.gender),
      field('Who sees my sexual orientation', vis.orientation), field('Who sees my interests and tags', vis.interests),
      field('Who sees when I’m online', vis.status), field('Who can message me', allowDm),
      el('h3', 'Discovery'), listed.node, findGender.node, findOrientation.node,
      el('p', 'Your name, username and picture are visible to signed-in people and in rooms.', 'hint')),
    el('button', 'Save profile', 'primary big'));
  form.querySelector('.picture button').type = 'button';
  form.onsubmit = attempt(async e => {
    e.preventDefault();
    account = await call('me', 'PUT', { avatar: picture, displayName: name.value, accent: accent.value, bio: bio.value,
      interests: split(interests.value), tags: split(tags.value), gender: gender.get(), genderOther: genderOther.value,
      orientation: orientation.get(), orientationOther: orientationOther.value,
      vis: Object.fromEntries(Object.entries(vis).map(([k, s]) => [k, s.value])),
      listed: listed.input.checked, filterGender: findGender.input.checked, filterOrientation: findOrientation.input.checked, allowDm: allowDm.value });
    myName = account.displayName;
    toast('Profile saved.');
  });

  const blockedList = box('stack');
  const loadBlocked = attempt(async () => {
    const { people } = await call('blocked');
    blockedList.replaceChildren(...(people.length ? people.map(p => box('blockedrow', el('span', \`\${p.displayName} @\${p.username}\`),
      button('Unblock', attempt(async () => { await call(\`users/\${p.username}/block\`, 'POST', { on: false }); loadBlocked(); })))) : [el('p', 'You haven’t blocked anyone.', 'hint')]));
  });
  loadBlocked();
  const signOut = attempt(async () => { await call('logout', 'POST', {}); store.set('session', ''); location.href = '/'; });
  const remove = attempt(async () => {
    const password = prompt('This permanently deletes your profile and messages. Type your password to confirm.');
    if (!password) return;
    await call('account', 'DELETE', { password });
    store.set('session', '');
    location.href = '/';
  });
  page.replaceChildren(
    box('pagehead', el('h1', 'Edit profile'), button('View my profile', () => openProfile(me.username))),
    form, section('Blocked people', blockedList),
    box('actions', button('Sign out', signOut), button('Delete account', remove, 'ghost danger')));
});

// ---------- moderation (site owner, at /admin) ----------
function renderAdmin() {
  showOnly('admin');
  const key = input('password', '', { placeholder: 'Admin key' });
  const list = box('stack');
  const admin = (path, method, body) => call('admin/' + path, method, body, { 'X-Admin-Key': key.value });
  const load = attempt(async () => {
    const { reports } = await admin('reports');
    list.replaceChildren(...(reports.length ? reports.map(r => add(el('section', null, 'card'),
      el('strong', \`@\${r.about} — \${r.reason}\`), el('small', \`Reported by @\${r.by}, \${new Date(r.at).toLocaleString()}\`, 'hint'),
      el('p', r.details), el('p', \`Name: \${r.profile.displayName} · Bio: \${r.profile.bio}\`, 'hint'),
      ...r.messages.map(m => el('p', \`\${m.from}: \${m.text}\`, 'hint')),
      box('actions', button('Suspend account', attempt(async () => { await admin('suspend', 'POST', { username: r.about, on: true }); toast('Suspended.'); }), 'danger'),
        button('Restore account', attempt(async () => { await admin('suspend', 'POST', { username: r.about, on: false }); toast('Restored.'); })),
        button('Dismiss report', attempt(async () => { await admin('dismiss', 'POST', { id: r.id }); load(); }))))) : [el('p', 'No reports.', 'hint')]));
  });
  const form = add(el('form', null, 'send'), key, el('button', 'Show reports', 'primary'));
  form.onsubmit = e => { e.preventDefault(); load(); };
  $('admin').replaceChildren(el('h1', 'Reports'), form, list);
}

// ---------- wiring (runs after app.js has loaded) ----------
document.addEventListener('DOMContentLoaded', () => {
  document.querySelectorAll('dialog .close').forEach(b => (b.onclick = () => b.closest('dialog').close()));
  $('messagesDialog').addEventListener('close', () => (openChat = null));
  $('signInBtn').onclick = () => openAuth();
  $('messagesBtn').onclick = () => openInbox();
  document.querySelectorAll('nav a[data-link]').forEach(a => (a.onclick = e => { e.preventDefault(); go(a.getAttribute('href')); }));
});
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

let account = null;
const authToken = () => store.get('session');
const send = msg => ws?.readyState === 1 && ws.send(JSON.stringify(msg));
const roomIdFromUrl = () => location.pathname.match(/^\\/r\\/([\\w-]+)$/)?.[1] || null;

function toast(text) {
  ([...document.querySelectorAll('dialog[open]')].pop() || document.body).append($('toast'));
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
  if (!id) { send({ type: 'lobby' }); return showPage(); }
  showOnly('lobby');
  await askName();
  send({ type: 'join', roomId: id, name: myName, clientId, ownerKey: store.get('owner:' + id) });
}
function go(path) { history.pushState(null, '', path); route(); }
function showLobby() { showOnly('lobby'); }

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
  ws.onopen = () => { if (authToken()) send({ type: 'auth', token: authToken() }); route(); };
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
    showOnly('room');
    $('title').textContent = room.name;
    $('messages').textContent = '';
    m.history.forEach(addMessage);
  },
  roster(m) { if (!you) return; members = m.members; syncConnections(); render(); },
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
  unread(m) { setUnread(m.count); },
  dm: onDm,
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
  [...inc.keys()].forEach(id => { if (!here.get(id)?.onStage || here.get(id).blocked) closeConn(inc, id); });
  [...out.keys()].forEach(id => { if (here.get(id)?.blocked) closeConn(out, id); });
  if (localStream && here.get(you)?.onStage) {
    members.forEach(m => { if (m.id !== you && !m.blocked && !out.has(m.id)) publishTo(m.id); });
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
  p.dataset.user = m.username || '';
  p.append(m.username ? button(m.name, () => openProfile(m.username), 'namelink') : el('b', m.name), el('span', m.text));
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
    const who = el('span');
    who.append(m.username ? button(m.name, () => openProfile(m.username), 'namelink') : el('em', m.name + (m.id === you ? '' : ' (guest)')), tags);
    li.append(who);
    if (!room.call && m.id !== you && !m.blocked) li.append(button('📞 Call', () => send({ type: 'call', to: m.id })));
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
      tile.append(el('span', s.name.slice(0, 1).toUpperCase(), 'avatar'), video,
        s.username ? button(s.name, () => openProfile(s.username), 'tag') : el('b', s.name));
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
fetch('/ice').then(r => r.json()).then(c => (iceConfig = c)).catch(() => {}).then(loadAccount).finally(connect);
`,
};

// ---------- HTTP ----------
const assets = { '/app.js': 'text/javascript', '/social.js': 'text/javascript', '/style.css': 'text/css' };
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url.startsWith('/api/')) return api(req, res);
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
  else if (/^\/(|discover|me|admin|r\/[\w-]+|u\/\w+)$/.test(url)) { file = 'index.html'; type = 'text/html'; }
  else { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': type + '; charset=utf-8', 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'same-origin' });
  res.end(PAGES[file]);
});

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
// (signed-in sockets carry ws.uid)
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
  room.members.forEach(viewer => send(viewer.ws, { type: 'roster', members: [...room.members.values()].map(m => ({
    id: m.id, name: db.user.get(m.uid)?.displayName || m.name, username: db.user.get(m.uid)?.username,
    owner: m.owner, onStage: m.onStage, hand: m.hand, invited: m.invited, blocked: blocked(viewer.uid, m.uid) })) }));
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
  auth(ws, msg) {
    const u = userFromToken(msg.token);
    if (!u) return;
    ws.uid = u.id;
    touch(u);
    send(ws, { type: 'unread', count: inbox(u).reduce((n, c) => n + c.unread, 0) });
  },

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
    const user = db.user.get(ws.uid);
    if (room.banned.has(clientId) || (user && room.banned.has(user.id))) return send(ws, { type: 'gone', text: 'The owner removed you from this room.' });
    if (room.allowed && !room.allowed.has(clientId)) return send(ws, { type: 'gone', text: 'That call is private.' });
    if (room.members.size >= (room.call ? 2 : MAX_MEMBERS)) return send(ws, { type: 'gone', text: room.call ? 'That call already has two people.' : 'That room is full.' });
    clearTimeout(room.timer);
    const member = { id: newId(), token: newId(18), ws, clientId, uid: user?.id, name: user?.displayName || clean(msg.name, 24) || 'Guest',
      owner: !!room.ownerKey && msg.ownerKey === room.ownerKey, onStage: false, hand: false, invited: false };
    room.members.set(member.id, member);
    ws.room = room;
    ws.member = member;
    send(ws, { type: 'joined', you: member.id, token: member.token, history: room.history.filter(e => !blocked(member.uid, e.uid)),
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
    post(room, { id: newId(), from: member.id, uid: member.uid, username: db.user.get(member.uid)?.username, name: member.name, text, at: now });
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
    if (!target || target === member || room.call || blocked(member.uid, target.uid)) return;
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
    if (target.uid) room.banned.add(target.uid);
    send(target.ws, { type: 'gone', text: 'The owner removed you from this room.' });
    leave(target.ws);
  }),

  // WebRTC handshake relay. dir "pub" = from the person sending media.
  signal(ws, msg) {
    const { room, member } = ws;
    const target = room?.members.get(msg.to);
    if (!target || blocked(member.uid, target.uid)) return;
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

loadData()
  .then(() => server.listen(PORT, () => console.log(`Open Mic running on http://localhost:${PORT}`)))
  .catch(e => { console.error('Could not load saved data:', e.message); process.exit(1); });
