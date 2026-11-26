// Plaka Savaşı – ücretsiz TikTok LIVE aracı sunucu
// Oyunu (index.html) yayınlar ve TikTok LIVE olaylarını oyuna düz JSON olarak iletir.
// Render.com ücretsiz planında çalışır: Build = npm install, Start = npm start
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import * as TLC from 'tiktok-live-connector';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PORT = process.env.PORT || 3000;
const SIGN_KEY = process.env.EULER_API_KEY || null; // isteğe bağlı, eulerstream.com ücretsiz anahtar
const Conn = TLC.TikTokLiveConnection || TLC.WebcastPushConnection;
if (SIGN_KEY && TLC.SignConfig) { try { TLC.SignConfig.apiKey = SIGN_KEY; } catch (e) {} }
console.log('tiktok-live-connector yüklendi. Euler anahtarı:', SIGN_KEY ? 'VAR' : 'YOK');
process.on('unhandledRejection', e => console.error('Yakalanmamış hata:', e && (e.stack || e)));
process.on('uncaughtException', e => console.error('Yakalanmamış istisna:', e && (e.stack || e)));
const EV = TLC.WebcastEvent || {};
const E = (k, fallback) => EV[k] || fallback;

const first = (...v) => { for (const x of v) if (x !== undefined && x !== null && x !== '') return x; };
function list(img) {
  if (!img) return undefined;
  if (typeof img === 'string') return [img];
  if (Array.isArray(img)) return img.filter(s => typeof s === 'string');
  const l = first(img.url, img.urlList, img.url_list, img.urls, img.giftPictureUrl);
  return list(l);
}
function user(d) {
  const u = d.user || d;
  return {
    uniqueId: String(first(u.uniqueId, u.userId, u.id, d.uniqueId, 'izleyici')),
    nickname: String(first(u.nickname, u.uniqueId, d.nickname, 'izleyici')),
    profilePictureUrl: first(list(u.profilePicture), list(u.avatarThumb), list(u.profilePictureUrl), list(d.profilePictureUrl))
  };
}

const rooms = new Map();
function send(room, obj) {
  const s = JSON.stringify(obj);
  for (const ws of room.clients) { try { ws.send(s); } catch (e) {} }
}

async function openRoom(uid, clientKey) {
  let r = rooms.get(uid);
  if (r) { clearTimeout(r.timer); return r; }
  r = { clients: new Set(), gifts: new Map(), conn: null, timer: null, state: 'connecting', error: null };
  rooms.set(uid, r);
  const opts = { processInitialData: false, enableExtendedGiftInfo: true, fetchRoomInfoOnConnect: false };
  const key = SIGN_KEY || clientKey || null;
  if (key) { opts.signApiKey = key; try { if (TLC.SignConfig && !TLC.SignConfig.apiKey) TLC.SignConfig.apiKey = key; } catch (e) {} }
  console.log(`[${uid}] Euler anahtarı: ${key ? 'VAR (' + (SIGN_KEY ? 'Render' : 'oyundan') + ')' : 'YOK'}`);
  const c = new Conn(uid, opts);
  r.conn = c;
  const on = (ev, fn) => { try { c.on(ev, d => { try { fn(d || {}); } catch (e) { console.error('olay hatası', e); } }); } catch (e) {} };

  on(E('CHAT', 'chat'), d => send(r, { type: 'chat', data: { user: user(d), comment: String(first(d.comment, d.content, '')) } }));
  on(E('LIKE', 'like'), d => send(r, { type: 'like', data: { user: user(d), likeCount: Number(first(d.likeCount, d.count, 1)) } }));
  on(E('FOLLOW', 'follow'), d => send(r, { type: 'follow', data: { user: user(d) } }));
  on(E('GIFT', 'gift'), d => {
    const det = d.giftDetails || d.gift || {};
    const id = first(d.giftId, det.id, det.giftId);
    const cat = r.gifts.get(id) || {};
    const ext = d.extendedGiftInfo || {};
    send(r, { type: 'gift', data: {
      user: user(d),
      giftId: id,
      giftName: String(first(det.giftName, det.name, d.giftName, ext.name, cat.name, 'Hediye')),
      diamondCount: Number(first(det.diamondCount, d.diamondCount, ext.diamond_count, cat.diamond_count, cat.diamondCount, 1)),
      repeatCount: Number(first(d.repeatCount, d.comboCount, 1)),
      repeatEnd: !!first(d.repeatEnd, false),
      giftType: first(det.giftType, d.giftType, cat.type),
      giftPictureUrl: first(list(det.giftImage && det.giftImage.giftPictureUrl), list(det.giftImage), list(det.image), list(det.icon), list(d.giftPictureUrl), list(ext.image), list(ext.icon), list(cat.image), list(cat.icon))
    } });
  });
  let evCount = 0;
  try { c.on('error', e => { console.error(`[${uid}] TikTok hata:`, e && (e.message || e.info || e)); }); } catch (e) {}
  ['chat', 'gift', 'like', 'follow', 'social', 'member'].forEach(n => { try { c.on(n, () => { if (++evCount <= 5 || evCount % 100 === 0) console.log(`[${uid}] olay #${evCount}: ${n}`); }); } catch (e) {} });
  on(E('STREAM_END', 'streamEnd'), () => send(r, { type: 'status', error: 'Yayın bitti' }));
  on(E('DISCONNECTED', 'disconnected'), () => { r.state = 'closed'; send(r, { type: 'status', error: 'TikTok bağlantısı koptu' }); closeRoom(uid, true); });

  console.log(`[${uid}] TikTok yayınına bağlanılıyor...`);
  try {
    await Promise.race([c.connect(), new Promise((_, rej) => setTimeout(() => rej(new Error('TikTok 30 saniyede cevap vermedi (yayın açık mı? kullanıcı adı doğru mu?)')), 30000))]);
    console.log(`[${uid}] BAĞLANDI ✅`);
    r.state = 'live';
    send(r, { type: 'status', msg: `@${uid} yayınına bağlandı` });
    try {
      const g = await (c.fetchAvailableGifts ? c.fetchAvailableGifts() : c.getAvailableGifts());
      (g || []).forEach(x => r.gifts.set(x.id, x));
    } catch (e) {}
  } catch (e) {
    r.state = 'error';
    r.error = String((e && (e.message || e.info)) || e).slice(0, 200);
    console.error(`[${uid}] BAĞLANAMADI ❌`, e && (e.stack || e.message || e));
    if (e && e.exception) console.error('Ayrıntı:', e.exception);
    send(r, { type: 'status', error: r.error });
    closeRoom(uid, true);
  }
  return r;
}
function closeRoom(uid, now) {
  const r = rooms.get(uid);
  if (!r) return;
  const kill = () => {
    try { r.conn && r.conn.disconnect && r.conn.disconnect(); } catch (e) {}
    for (const ws of r.clients) { try { ws.close(4000, (r.error || 'kapandı').slice(0, 100)); } catch (e) {} }
    rooms.delete(uid);
  };
  clearTimeout(r.timer);
  if (now) kill(); else r.timer = setTimeout(kill, 60000);
}

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/relay-info') {
    res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    res.end(JSON.stringify({ relay: true, version: 1, rooms: rooms.size }));
    return;
  }
  if (u.pathname === '/' || u.pathname === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (e, b) => {
      if (e) { res.writeHead(500); res.end('index.html bulunamadı'); return; }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(b);
    });
    return;
  }
  res.writeHead(404); res.end('yok');
});

const wss = new WebSocketServer({ server, path: '/ws' });
wss.on('connection', async (ws, req) => {
  const u = new URL(req.url, 'http://x');
  const uid = String(u.searchParams.get('u') || '').replace(/^@/, '').trim().toLowerCase();
  if (!/^[a-z0-9._]{2,40}$/.test(uid)) { ws.close(4400, 'Geçersiz kullanıcı adı'); return; }
  ws.on('message', m => { if (String(m) === 'ping') { try { ws.send('{"type":"pong"}'); } catch (e) {} } });
  const ck = String(u.searchParams.get('k') || '').trim().slice(0, 200) || null;
  const r = await openRoom(uid, ck);
  if (!rooms.has(uid)) { try { ws.close(4000, (r.error || 'Bağlanamadı').slice(0, 100)); } catch (e) {} return; }
  r.clients.add(ws);
  if (r.state === 'live') ws.send(JSON.stringify({ type: 'status', msg: `@${uid} yayınına bağlandı` }));
  ws.on('close', () => { r.clients.delete(ws); if (!r.clients.size) closeRoom(uid, false); });
});

server.listen(PORT, () => console.log('Plaka Savaşı sunucusu çalışıyor, port', PORT));
