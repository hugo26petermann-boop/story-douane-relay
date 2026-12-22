// Story Douane — relais EulerStream -> jeu
// Cloudflare Worker + Durable Object (offre gratuite).
//
// Le jeu se connecte à :  wss://<ton-worker>.workers.dev/<ACCESS_TOKEN>
// Le relais garde la clé EulerStream (secret, jamais dans le jeu) et renvoie au
// jeu des messages au format TikFinity : { event: 'chat' | 'gift', data: {...} }.
//
// Secrets à définir dans Cloudflare (Settings > Variables and Secrets) :
//   EULER_API_KEY   clé API EulerStream   (ou EULER_JWT : jeton limité à ton pseudo)
//   TIKTOK_USER     pseudo TikTok, sans @
//   ACCESS_TOKEN    mot de passe du relais (lettres et chiffres uniquement)
// Facultatif :
//   ALLOWED_ORIGINS  ex. https://tonpseudo.github.io  (plusieurs : séparés par des virgules)

const MAX_CLIENTS = 5;
const PING_MS = 25000;
const DEFAULT_UPSTREAM = 'https://ws.eulerstream.com';

const str = v => (v == null ? '' : String(v));
const num = v => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
const reply = (body, status) => new Response(body, { status, headers: { 'content-type': 'text/plain; charset=utf-8', 'cache-control': 'no-store' } });

function safeEqual(a, b) {
  const x = new TextEncoder().encode(str(a)), y = new TextEncoder().encode(str(b));
  let diff = x.length ^ y.length;
  const n = Math.max(x.length, y.length);
  for (let i = 0; i < n; i++) diff |= (x[i] || 0) ^ (y[i] || 0);
  return diff === 0;
}

/* ---------- Worker d'entrée : contrôle d'accès puis passage au Durable Object ---------- */
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const parts = url.pathname.split('/').filter(Boolean);
    if (!parts.length) return reply('Story Douane relay : en ligne', 200);
    if (!env.ACCESS_TOKEN || !safeEqual(parts[0], env.ACCESS_TOKEN)) return reply('Non autorisé', 401);

    const isWs = (request.headers.get('Upgrade') || '').toLowerCase() === 'websocket';
    if (isWs) {
      const allowed = str(env.ALLOWED_ORIGINS).split(',').map(s => s.trim()).filter(Boolean);
      const origin = request.headers.get('Origin');
      if (allowed.length && origin && !allowed.includes(origin)) return reply('Origine refusée', 403);
    }
    return env.RELAY.get(env.RELAY.idFromName('main')).fetch(request);
  }
};

/* ---------- Conversion des messages Euler -> format du jeu ---------- */
function detect(item) {
  if (!item || typeof item !== 'object') return null;
  let type = item.type ?? item.event ?? item.messageType ?? item.method;
  let data = item.data ?? item.payload ?? item;
  if (type == null) {
    const k = Object.keys(item).find(k => /(chat|gift)message$/i.test(k));
    if (k) { type = k; data = item[k]; }
  }
  return { type: str(type), data: data && typeof data === 'object' ? data : {} };
}

function avatarOf(u, d) {
  const urls = [];
  const pp = u.profilePicture ?? u.avatarThumb ?? u.avatar ?? null;
  if (pp && typeof pp === 'object') {
    for (const k of ['urls', 'url', 'urlList']) {
      const v = pp[k];
      if (Array.isArray(v)) urls.push(...v); else if (typeof v === 'string') urls.push(v);
    }
  }
  for (const v of [u.profilePictureUrl, d.profilePictureUrl]) if (typeof v === 'string') urls.push(v);
  const ok = urls.filter(x => typeof x === 'string' && x.startsWith('http'));
  return ok.find(x => !/\.heic(\?|$)/i.test(x)) || ok[0] || '';
}

function toGame(type, d) {
  const n = type.toLowerCase();
  const u = d.user || d.User || {};
  const uniqueId = str(u.uniqueId ?? u.unique_id ?? d.uniqueId ?? u.displayId);
  const nickname = str(u.nickname ?? d.nickname ?? uniqueId);
  const profilePictureUrl = avatarOf(u, d);

  if (n === 'chat' || n.endsWith('chatmessage')) {
    const comment = str(d.comment ?? d.content);
    if (!comment) return { kind: 'other' };
    return { kind: 'chat', out: { event: 'chat', data: { uniqueId, nickname, comment, profilePictureUrl } } };
  }
  if (n === 'gift' || n.endsWith('giftmessage')) {
    const gd = d.giftDetails || d.gift || {};
    return {
      kind: 'gift',
      out: {
        event: 'gift',
        data: {
          uniqueId, nickname, profilePictureUrl,
          giftName: str(gd.giftName ?? gd.name ?? d.giftName),
          giftType: num(gd.giftType ?? d.giftType),
          repeatCount: num(d.repeatCount ?? d.comboCount) || 1,
          repeatEnd: d.repeatEnd === true || d.repeatEnd === 1 || d.repeatEnd === '1'
        }
      }
    };
  }
  return { kind: 'other' };
}

/* ---------- Durable Object : une seule connexion Euler partagée par tous les écrans ---------- */
export class Relay {
  constructor(state, env) {
    this.env = env;
    this.clients = new Set();
    this.upstream = null;
    this.connecting = false;
    this.retryTimer = null;
    this.pingTimer = null;
    this.backoff = 5000;
    this.state = 'idle';
    this.startedAt = Date.now();
    this.lastClose = null;
    this.lastMessageAt = 0;
    this.counts = { chat: 0, gift: 0, other: 0 };
    this.types = {};
  }

  async fetch(request) {
    const parts = new URL(request.url).pathname.split('/').filter(Boolean);
    if (parts[1] === 'status') return this.statusResponse();
    if ((request.headers.get('Upgrade') || '').toLowerCase() !== 'websocket') return reply('WebSocket requis', 426);
    if (this.clients.size >= MAX_CLIENTS) return reply('Trop de connexions', 429);

    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    this.clients.add(server);
    const drop = () => {
      if (!this.clients.delete(server)) return;
      try { server.close(1000, 'bye'); } catch (_) {}
      if (!this.clients.size) this.stopAll();
    };
    server.addEventListener('close', drop);
    server.addEventListener('error', drop);
    this.safeSend(server, { event: 'relayStatus', data: { state: this.state } });
    this.startPing();
    this.ensureUpstream();
    return new Response(null, { status: 101, webSocket: client });
  }

  safeSend(ws, obj) { try { ws.send(JSON.stringify(obj)); } catch (_) { this.clients.delete(ws); } }
  broadcast(obj) {
    const s = JSON.stringify(obj);
    for (const c of [...this.clients]) { try { c.send(s); } catch (_) { this.clients.delete(c); } }
  }
  setState(s) {
    if (this.state === s) return;
    this.state = s;
    this.broadcast({ event: 'relayStatus', data: { state: s, code: this.lastClose ? this.lastClose.code : 0 } });
  }
  startPing() {
    if (this.pingTimer) return;
    this.pingTimer = setInterval(() => this.broadcast({ event: 'ping', data: { t: Date.now() } }), PING_MS);
  }
  nextBackoff() { const d = this.backoff; this.backoff = Math.min(60000, this.backoff * 2); return d; }
  scheduleRetry(ms) {
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = setTimeout(() => { this.retryTimer = null; this.connect(); }, ms);
  }
  ensureUpstream() {
    if (this.upstream || this.connecting || this.retryTimer || !this.clients.size) return;
    this.connect();
  }
  stopAll() {
    if (this.retryTimer) { clearTimeout(this.retryTimer); this.retryTimer = null; }
    if (this.pingTimer) { clearInterval(this.pingTimer); this.pingTimer = null; }
    const ws = this.upstream;
    this.upstream = null;
    if (ws) { try { ws.close(1000, 'bye'); } catch (_) {} }
    this.state = 'idle';
  }

  async connect() {
    if (this.upstream || this.connecting || !this.clients.size) return;
    const env = this.env;
    const user = str(env.TIKTOK_USER).trim().replace(/^@/, '');
    const jwt = str(env.EULER_JWT).trim(), apiKey = str(env.EULER_API_KEY).trim();
    if (!user || (!jwt && !apiKey)) {
      this.lastClose = { code: 0, reason: 'Secrets manquants (TIKTOK_USER et EULER_API_KEY)', at: Date.now() };
      this.setState('error');
      this.scheduleRetry(60000);
      return;
    }

    this.connecting = true;
    this.setState('connecting');
    const q = new URLSearchParams({ uniqueId: user, 'features.bundleEvents': 'true' });
    q.set(jwt ? 'jwtKey' : 'apiKey', jwt || apiKey);
    const base = str(env.EULER_WS_BASE || DEFAULT_UPSTREAM).replace(/^wss:/, 'https:').replace(/^ws:/, 'http:').replace(/\/+$/, '');

    let resp;
    try { resp = await fetch(base + '/?' + q.toString(), { headers: { Upgrade: 'websocket' } }); }
    catch (_) {
      this.connecting = false;
      this.lastClose = { code: 0, reason: 'Réseau indisponible', at: Date.now() };
      this.setState('waiting');
      this.scheduleRetry(this.nextBackoff());
      return;
    }
    this.connecting = false;

    const ws = resp.webSocket;
    if (!ws) {
      const s = resp.status;
      this.lastClose = { code: s, reason: 'HTTP ' + s, at: Date.now() };
      if (s === 400 || s === 401 || s === 403) { this.setState('error'); this.scheduleRetry(300000); }
      else if (s === 429) { this.setState('waiting'); this.scheduleRetry(30000); }
      else { this.setState('error'); this.scheduleRetry(this.nextBackoff()); }
      return;
    }
    ws.accept();
    if (!this.clients.size) { try { ws.close(1000, 'bye'); } catch (_) {} return; }
    this.upstream = ws;
    this.setState('connected');
    ws.addEventListener('message', ev => this.onUpstream(ev.data));
    ws.addEventListener('close', ev => this.onUpstreamClose(ws, ev.code, ev.reason));
    ws.addEventListener('error', () => {});
  }

  onUpstreamClose(ws, code, reason) {
    if (this.upstream !== ws) return;
    this.upstream = null;
    try { ws.close(code === 1000 || (code >= 3000 && code <= 4999) ? code : 1000, 'bye'); } catch (_) {}
    this.lastClose = { code, reason: str(reason).slice(0, 200), at: Date.now() };
    if (!this.clients.size) { this.state = 'idle'; return; }

    let state = 'waiting', delay;
    if (code === 4400 || code === 4401 || code === 4403) { state = 'error'; delay = 300000; }  // clé ou pseudo refusés
    else if (code === 4404 || code === 4005) { state = 'offline'; delay = 20000; }             // pas en live / live terminé
    else if (code === 4429) delay = 30000;                                                      // trop de connexions
    else if (code === 4555) delay = 1000;                                                       // limite de 8 h : on se reconnecte
    else delay = this.nextBackoff();
    this.setState(state);
    this.scheduleRetry(delay);
  }

  onUpstream(data) {
    let msg;
    try { msg = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data)); }
    catch (_) { this.counts.other++; return; }
    this.backoff = 5000;
    this.lastMessageAt = Date.now();
    const list = msg && Array.isArray(msg.messages) ? msg.messages : [msg];
    for (const item of list) {
      const m = detect(item);
      if (!m) continue;
      const key = m.type || '?';
      if (this.types[key] || Object.keys(this.types).length < 40) this.types[key] = (this.types[key] || 0) + 1;
      const r = toGame(m.type, m.data);
      this.counts[r.kind]++;
      if (r.out) this.broadcast(r.out);
    }
  }

  statusResponse() {
    const e = this.env;
    const body = {
      ok: true,
      state: this.state,
      tiktokUser: str(e.TIKTOK_USER).replace(/^@/, '') || null,
      secrets: { EULER_API_KEY: !!str(e.EULER_API_KEY).trim(), EULER_JWT: !!str(e.EULER_JWT).trim(), TIKTOK_USER: !!str(e.TIKTOK_USER).trim() },
      clients: this.clients.size,
      counts: this.counts,
      eventTypesSeen: this.types,
      lastClose: this.lastClose,
      lastMessageSecondsAgo: this.lastMessageAt ? Math.round((Date.now() - this.lastMessageAt) / 1000) : null
    };
    return new Response(JSON.stringify(body, null, 2), { headers: { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' } });
  }
}
