'use strict';
const fs = require('fs');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');

const ROOT = path.resolve(__dirname, '..');
const DATA = path.join(ROOT, 'data');
// Global fetch timeout: any fetch without its own signal gets 20 s.
if (!globalThis.__fetchWrapped) { const of = globalThis.fetch; globalThis.fetch = (u, o = {}) => of(u, o.signal ? o : { ...o, signal: AbortSignal.timeout(20000) }); globalThis.__fetchWrapped = true; }
fs.mkdirSync(DATA, { recursive: true });

const db = new DatabaseSync(path.join(DATA, 'launches.db'));
// wal_autocheckpoint=0 in the monitor: the automatic checkpoint ran synchronously on the event loop after a commit (WAL 276 MB, slow disk,
// validate scanning 1.4 GB) -> 7-33 s loop stalls + 'database is locked' for other writers. monitor.js checkpoints from a child process instead.
// journal_size_limit 64 MB (2026-10-12): the WAL is reset/reused after litestream/our PASSIVE checkpoints but the file kept its 1.5 GB
// high-water size; with the limit SQLite truncates it to 64 MB at the next reset (fast ftruncate, no extra lock).
// 2026-10-30 (approved proposal): in the monitor process busy_timeout 8000 -> 2000 ms plus a lock-storm guard + retry queue (lib/dbbusy.js):
// 8 s waits stacked into > 60 s event-loop stalls (watchdog SIGKILL). Other processes that load this file keep 8000 ms and no guard.
const IS_MONITOR = !!(require.main && /monitor\.js$/.test(require.main.filename));
const BUSY_MS = IS_MONITOR ? Number(process.env.MONITOR_BUSY_MS || 2000) : 8000;
db.exec(`PRAGMA journal_mode=WAL; PRAGMA journal_size_limit=67108864; PRAGMA busy_timeout=${BUSY_MS}; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=${process.env.WAL_AUTOCHECKPOINT || (IS_MONITOR ? 0 : 1000)};
CREATE TABLE IF NOT EXISTS launches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_utc TEXT NOT NULL, ts_dubai TEXT NOT NULL, ts_ms INTEGER NOT NULL,
  chain TEXT NOT NULL, pad TEXT NOT NULL, source TEXT NOT NULL,
  token TEXT NOT NULL, name TEXT, symbol TEXT, creator TEXT, quote TEXT,
  tx TEXT, extras TEXT, UNIQUE(chain, token));
CREATE INDEX IF NOT EXISTS ix_l_ts ON launches(ts_ms);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_utc TEXT, ts_dubai TEXT, ts_ms INTEGER, chain TEXT, kind TEXT, pad TEXT,
  token TEXT, tx TEXT, extras TEXT, UNIQUE(chain, kind, token, tx));`);
const BUSY = IS_MONITOR && process.env.DBBUSY_GUARD !== '0' ? require('./dbbusy').create(db, { normalMs: BUSY_MS, walFile: path.join(DATA, 'dbbusy-queue.jsonl'),
  log: (m) => console.log(new Date().toISOString(), m), replayFn: (kind, d) => replayWrite(kind, d) }) : null;
const insL = db.prepare(`INSERT OR IGNORE INTO launches
 (ts_utc,ts_dubai,ts_ms,chain,pad,source,token,name,symbol,creator,quote,tx,extras)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`);
const insE = db.prepare(`INSERT OR IGNORE INTO events
 (ts_utc,ts_dubai,ts_ms,chain,kind,pad,token,tx,extras) VALUES (?,?,?,?,?,?,?,?,?)`);
const updNS = db.prepare(`UPDATE launches SET name=COALESCE(name,?), symbol=COALESCE(symbol,?) WHERE chain=? AND token=?`);

function times(ms = Date.now()) {
  const d = new Date(ms);
  const dubai = new Date(ms + 4 * 3600e3).toISOString().replace('T', ' ').slice(0, 19) + ' +04';
  return { ms, utc: d.toISOString(), dubai };
}

const jsonl = fs.createWriteStream(path.join(DATA, 'launches.jsonl'), { flags: 'a' });
function log(...a) { console.log(new Date().toISOString(), ...a.map((x) => (typeof x === 'string' ? redact(x) : x))); }

const health = { started: times().utc, pid: process.pid, sources: {} };
function src(name) {
  return (health.sources[name] ||= { status: 'starting', lastEvent: null, lastEventMs: null,
    launches: 0, events: 0, dupes: 0, errors: 0, lastError: null, note: null, lastActivity: null });
}
const SECRETS = ['HELIUS_API_KEY', 'ALCHEMY_KEY', 'PUMPPORTAL_API_KEY', 'XAI_API_KEY', 'OPENROUTER_API_KEY'].map((k) => process.env[k]).filter((v) => v && v.length >= 6);
const redact = (x) => { let t = String(x).replace(/(api-key=|\/v2\/)[A-Za-z0-9_-]{8,}/gi, '$1***'); for (const v of SECRETS) t = t.split(v).join('***'); return t; };
function srcErr(name, e) {
  const s = src(name); s.errors++; s.lastError = `${times().utc} ${redact(e && e.message || e).slice(0, 300)}`;
  log(`[${name}] ERROR`, s.lastError);
}

/** rec: {chain,pad,source,token,name,symbol,creator,quote,tx,extras} */
// 10-30: a busy/locked failure is queued (lib/dbbusy.js) and retried when the lock frees instead of being thrown and lost. The retry runs
// the same function, so the row, the jsonl line, the 'launch'/'event' bus emit and the log happen then (late, with the original ms);
// the caller gets false/undefined meanwhile (as for a duplicate). Non-busy errors still throw. Without the guard (other processes) nothing changes.
const busyQ = (e, kind, data, fn) => { if (!BUSY || !BUSY.isBusy(e)) return false; BUSY.enqueue(kind, data, fn); return true; };
function recordLaunch(rec) {
  const ms = rec.ms || Date.now();
  try { return recordLaunchAt(rec, ms); } catch (e) { if (busyQ(e, 'launch', { rec, ms }, () => recordLaunchAt(rec, ms))) return false; throw e; }
}
function recordLaunchAt(rec, ms) {
  const t = times(ms);
  const r = insL.run(t.utc, t.dubai, t.ms, rec.chain, rec.pad, rec.source, String(rec.token),
    rec.name ?? null, rec.symbol ?? null, rec.creator ?? null, rec.quote ?? null, rec.tx ?? null,
    JSON.stringify(rec.extras ?? {}));
  const s = src(rec.source);
  if (r.changes) {
    s.launches++; s.lastEvent = t.utc; s.lastEventMs = t.ms;
    jsonl.write(JSON.stringify({ type: 'launch', ts_utc: t.utc, ts_dubai: t.dubai, ...rec }) + '\n');
    try { bus.emit('launch', { ...rec, ms: t.ms }); } catch (e) { log('launch listener error', e.message); }
    log(`[${rec.source}] LAUNCH ${rec.chain}/${rec.pad} ${rec.token} ${rec.symbol || ''}`);
    return true;
  }
  s.dupes++; return false;
}
function recordEvent(rec) { // migrations / graduations
  const ms = rec.ms || Date.now();
  try { return recordEventAt(rec, ms); } catch (e) { if (busyQ(e, 'event', { rec, ms }, () => recordEventAt(rec, ms))) return; throw e; }
}
function recordEventAt(rec, ms) {
  const t = times(ms);
  const r = insE.run(t.utc, t.dubai, t.ms, rec.chain, rec.kind, rec.pad, String(rec.token), rec.tx ?? '', JSON.stringify(rec.extras ?? {}));
  const s = src(rec.source);
  if (r.changes) {
    s.events++; s.lastEvent = t.utc; s.lastEventMs = t.ms;
    jsonl.write(JSON.stringify({ type: rec.kind, ts_utc: t.utc, ts_dubai: t.dubai, ...rec }) + '\n');
    try { bus.emit('event', { ...rec, ms: t.ms }); } catch (e) { log('event listener error', e.message); }
  }
}
function setNameSymbol(chain, token, name, symbol) {
  const run = () => updNS.run(name ?? null, symbol ?? null, chain, token);
  try { run(); } catch (e) { if (busyQ(e, 'ns', { chain, token, name, symbol }, run)) return; throw e; }
}
// crash/kill replay (DB rows only: no jsonl line, no bus event, no alert path; INSERT OR IGNORE / COALESCE make it idempotent)
function replayWrite(kind, d) {
  if (kind === 'launch') { const { rec, ms } = d, t = times(ms); insL.run(t.utc, t.dubai, t.ms, rec.chain, rec.pad, rec.source, String(rec.token), rec.name ?? null, rec.symbol ?? null, rec.creator ?? null, rec.quote ?? null, rec.tx ?? null, JSON.stringify(rec.extras ?? {})); }
  else if (kind === 'event') { const { rec, ms } = d, t = times(ms); insE.run(t.utc, t.dubai, t.ms, rec.chain, rec.kind, rec.pad, String(rec.token), rec.tx ?? '', JSON.stringify(rec.extras ?? {})); }
  else if (kind === 'ns') updNS.run(d.name ?? null, d.symbol ?? null, d.chain, d.token);
}
if (BUSY) { health.dbBusy = BUSY.st; try { BUSY.replay(replayWrite); } catch (e) { log('[dbbusy] start-up replay failed', e.message); } }

function writeHealth() {
  health.updated = times().utc; health.calls = callStats();
  const f = path.join(DATA, 'health.json');
  fs.writeFileSync(f + '.tmp', JSON.stringify(health, null, 2)); fs.renameSync(f + '.tmp', f);
}

const EventEmitter = require('events');
const bus = new EventEmitter(); bus.setMaxListeners(50);
const calls = {}; // provider -> {total, hour:[ts...]}
function countCall(p) { const c = (calls[p] ||= { total: 0, recent: [] }); c.total++; c.recent.push(Date.now()); if (c.recent.length > 20000) c.recent.splice(0, 10000); }
function callStats() { const o = {}, h = Date.now() - 3600e3; for (const [p, c] of Object.entries(calls)) o[p] = { total: c.total, lastHour: c.recent.filter((t) => t > h).length }; return o; }
// ---- PumpPortal token-trade subscription manager (refcounted; all traffic goes over the ONE socket) ----
const ppWanted = new Map(); // mint -> Set(owner)
const ppPending = { sub: new Set(), unsub: new Set() };
function ppWant(mint, owner) { let o = ppWanted.get(mint); if (!o) { o = new Set(); ppWanted.set(mint, o); ppPending.unsub.delete(mint); ppPending.sub.add(mint); } o.add(owner); }
function ppRelease(mint, owner) { const o = ppWanted.get(mint); if (!o) return; o.delete(owner); if (!o.size) { ppWanted.delete(mint); ppPending.sub.delete(mint); ppPending.unsub.add(mint); } }
function ppFlush(all = false) { // called by pumpportal module every 1s and on (re)connect
  const send = module.exports.ppSend; if (!send || module.exports.ppTradeDisabled) return;
  const chunk = (set, method) => { const keys = [...set]; for (let i = 0; i < keys.length; i += 50) if (send({ method, keys: keys.slice(i, i + 50) })) keys.slice(i, i + 50).forEach((k) => set.delete(k)); else return; };
  if (all) { ppPending.sub = new Set(ppWanted.keys()); ppPending.unsub.clear(); }
  chunk(ppPending.unsub, 'unsubscribeTokenTrade'); chunk(ppPending.sub, 'subscribeTokenTrade');
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Throttled queue: conc workers (default 1 = serial), minGap ms between starts per worker. */
class Throttle {
  // minGap = min ms between call starts per worker; conc = parallel workers (1 = strictly serial, the old behaviour)
  constructor(minGap, max = 500, conc = 1, timeoutMs = Number(process.env.THROTTLE_TIMEOUT_MS || 60000)) { this.timeoutMs = timeoutMs; this.minGap = minGap; this.max = max; this.q = []; this.workers = 0; this.conc = conc; this.dropped = 0; }
  get running() { return this.workers > 0; }
  push(fn) {
    if (this.q.length >= this.max) { this.dropped++; return Promise.resolve(null); }
    return new Promise((res) => { this.q.push([fn, res]); this.run(); });
  }
  async run() {
    if (this.workers >= this.conc) return; this.workers++;
    try {
      while (this.q.length) {
        const [fn, res] = this.q.shift(); const t0 = Date.now();
        // per-call timeout: one hung call (fetch body / hostguard wait that never settles) used to block the queue forever ->
        // snapshotter cycles 'stuck 300s' repeatedly 10-11 14:40-15:00Z until the supervisor restarted the process
        let to; try { res(await Promise.race([fn(), new Promise((_, rej) => { to = setTimeout(() => rej(new Error('throttle call timeout')), this.timeoutMs); })])); } catch (e) { if (e && e.message === 'throttle call timeout') this.timeouts = (this.timeouts || 0) + 1; res(null); } finally { clearTimeout(to); }
        const w = this.minGap - (Date.now() - t0); if (w > 0) await sleep(w);
      }
    } finally { this.workers--; }
  }
}

function loadState() { try { return JSON.parse(fs.readFileSync(path.join(DATA, 'state.json'), 'utf8')); } catch { return {}; } }
function saveState(s) { const f = path.join(DATA, 'state.json'); fs.writeFileSync(f + '.tmp', JSON.stringify(s, null, 2)); fs.renameSync(f + '.tmp', f); }

module.exports = { dbBusy: BUSY, ppWant, ppRelease, ppFlush, ppWanted, bus, countCall, callStats, redact, db, times, log, health, src, srcErr, recordLaunch, recordEvent, setNameSymbol, writeHealth, sleep, Throttle, loadState, saveState, ROOT, DATA };
