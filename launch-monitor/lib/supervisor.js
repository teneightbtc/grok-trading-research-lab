'use strict';
// Module supervisor (reliability fix 2026-10-11): on 10-11 09:37Z pumpchain/candles/curves/snapshotter hit 'database is locked' during
// start (an outside writer held the WAL write lock), pumpchain stayed 'failed-to-start' while the process lived on -> 35 min trade gap.
//  1. startModule(): start with retry + exponential backoff (2s..120s, MAX_TRIES) - require-time failures are retried cleanly (Node does
//     not cache a module whose top level threw); start() failures are retried too (busy errors always, others up to MAX_TRIES).
//  2. liveness loop (60 s): each module has a progress probe (counter or timestamp). Failed/dead -> restart attempt; running but stale
//     beyond its limit -> health fail; stale beyond 2x limit -> process exit(1) so systemd restarts the whole process cleanly
//     (in-process re-start of a live module would double its intervals). Self-exits rate-limited (MAX_EXITS_PER_H) via data/supervisor-state.json.
//  2b. (2026-10-16h) modules with a `reconnect` probe (pumpportal websocket) never take the whole process down while the main feed is alive:
//     stale beyond staleMs -> ask the module to reconnect its own socket (C.reconnect[name]), retried with backoff (staleMs, 2x, 4x, cap 60 min).
//     The 2x-stale process exit stays only as a last resort when the main gRPC/on-chain feed (MAIN_FEED probes) is ALSO stale.
//  3. selfCheck() ~120 s after start: every enabled module up, DB writable (BEGIN IMMEDIATE probe), trades flowing -> health.selfcheck.
const fs = require('fs'), path = require('path');
const C = require('./common');
const env = (k, d) => (process.env[k] != null ? Number(process.env[k]) : d);
const MAX_TRIES = env('SUP_MAX_TRIES', 12), MAX_EXITS_PER_H = env('SUP_MAX_EXITS_PER_H', 3);
const busy = (e) => /database is locked|SQLITE_BUSY|database table is locked/i.test(String(e && e.message || e));
// progress probes: metric = counter on health.sources[name] that must advance; ts = ISO timestamp field. staleMs: how long without progress is unhealthy.
const PROBES = {
  pumpchain: { metric: 'progressAt', staleMs: 150e3 }  /* = trades, refreshed each minute; frozen while AMM coverage degraded > 5 min */, candles: { metric: 'candlesWritten', staleMs: 150e3 },
  pumpgrpc: { metric: 'progressAt', staleMs: 5 * 60e3 } /* +1/min while gRPC streams OR pumpchain trades advance (standby); a provider outage alone never restarts */,
  pumpportal: { metric: 'launches', staleMs: 15 * 60e3, reconnect: true } /* own websocket reconnect; full restart only if main feed also dead */, snapshotter: { ts: 'lastActivity', staleMs: 150e3 } /* cycles every 5 s; 10-11 stall went 20 min undetected-to-restart */,
  robinhood: { ts: 'lastActivity', staleMs: 15 * 60e3 }, scanner: { ts: 'lastActivity', staleMs: 10 * 60e3 }, newpads: { ts: 'lastActivity', staleMs: 15 * 60e3 },
};
const MAIN_FEED = ['pumpgrpc', 'pumpchain']; // main trade feed modules: alive if ANY enabled one progressed within its staleMs
const RECONNECT_MAX_GAP_MS = env('SUP_RECONNECT_MAX_GAP_MS', 60 * 60e3);
const SF = () => path.join(C.DATA, 'supervisor-state.json');
const ld = () => { try { return JSON.parse(fs.readFileSync(SF(), 'utf8')); } catch { return { exits: [] }; } };
const sv = (o) => { try { fs.writeFileSync(SF(), JSON.stringify(o)); } catch {} };

// FIX 16 (2026-10-22): transactional module start. On 10-22 06:51 Dubai the scanner's start() threw 'database is locked' halfway
// (after it had registered bus listeners and a non-configurable health getter); every retry then failed ('Cannot redefine property')
// and the scanner stayed DEAD for 33 min (no lane1/padgrad evaluations). tracked() records the bus/process listeners, intervals and
// timeouts that a synchronous start() registers; if start() throws they are all removed before the retry, so a retry starts from a
// clean slate (no duplicate handlers / doubled intervals). On success the undo is kept as the module's teardown (used by tests and
// before an in-process re-init). Sockets opened by a start() that later throws are not tracked (wsconn sources open them last).
function tracked(fn, emitters = [C.bus, process]) {
  const before = emitters.map((em) => new Map(em.eventNames().map((e) => [e, new Set(em.rawListeners(e))])));
  const ivs = [], tos = [], gI = global.setInterval, gT = global.setTimeout;
  const undo = () => {
    for (const h of ivs) clearInterval(h); for (const h of tos) clearTimeout(h); ivs.length = tos.length = 0;
    emitters.forEach((em, i) => { for (const e of em.eventNames()) { const was = before[i].get(e) || new Set(); for (const l of em.rawListeners(e)) if (!was.has(l)) em.removeListener(e, l.listener || l); } });
  };
  global.setInterval = function (...a) { const h = gI.apply(this, a); ivs.push(h); return h; };
  global.setTimeout = function (...a) { const h = gT.apply(this, a); tos.push(h); return h; };
  try { const r = fn(); return { result: r, undo }; }
  catch (e) { global.setInterval = gI; global.setTimeout = gT; undo(); throw e; }
  finally { global.setInterval = gI; global.setTimeout = gT; }
}

function createSupervisor({ sources, startFn, now = () => Date.now(), exit = (c) => process.exit(c), setTimer = setTimeout, probes = PROBES, health = C.health,
  reconnect = (name, why) => { const f = C.reconnect && C.reconnect[name]; if (typeof f !== 'function') return 'no-hook'; return f(why); }, mainFeed = MAIN_FEED }) {
  const sup = (health.supervisor ||= { ok: true, restarts: 0, startRetries: 0, deadModules: [], selfExits: 0, notes: [] });
  const mods = new Map(); // name -> {tries, state, lastVal, lastProgress}
  const note = (m) => { sup.notes.push(`${C.times(now()).utc} ${m}`); if (sup.notes.length > 30) sup.notes.shift(); C.log('[supervisor]', m); };
  function attempt(name) {
    const m = mods.get(name); m.tries++;
    try { if (m.teardown) { try { m.teardown(); } catch {} m.teardown = null; } m.teardown = tracked(() => startFn(name)).undo; m.state = 'up'; m.lastProgress = now(); m.lastVal = undefined; if (m.tries > 1) { sup.restarts++; note(`${name} started on attempt ${m.tries}`); } C.src(name).status = C.src(name).status === 'failed-to-start' ? 'up' : C.src(name).status; return true; }
    catch (e) {
      C.srcErr(name, e); const s = C.src(name); s.status = 'failed-to-start';
      const retry = m.tries < MAX_TRIES && (busy(e) || m.tries < 5);
      if (!retry) { m.state = 'dead'; s.status = 'dead'; note(`${name} DEAD after ${m.tries} tries: ${C.redact(e.message || e).slice(0, 120)}`); return false; }
      const wait = Math.min(120e3, 2000 * 2 ** (m.tries - 1)); m.state = 'retrying'; sup.startRetries++;
      note(`${name} start failed (${busy(e) ? 'db busy' : 'error'}), retry ${m.tries}/${MAX_TRIES} in ${Math.round(wait / 1000)}s`);
      setTimer(() => attempt(name), wait); return false;
    }
  }
  function startAll() { for (const n of sources) { mods.set(n, { tries: 0, state: 'starting' }); attempt(n); } }
  function progressVal(name) { const p = probes[name], s = C.src(name); if (!p) return null; return p.metric ? s[p.metric] : s[p.ts]; }
  function mainFeedAlive(t) { // true if any enabled main-feed module is up and progressed within its staleMs; false if none enabled/alive
    for (const n of mainFeed) { const m = mods.get(n), p = probes[n]; if (!m || !p || m.state !== 'up') continue; if (t - (m.lastProgress || t) <= p.staleMs) return true; }
    return false;
  }
  function check() {
    const t = now(), dead = [], stale = [];
    for (const [name, m] of mods) {
      if (m.state === 'dead') { dead.push(name); if (!m.revivedAt || t - m.revivedAt > 10 * 60e3) { m.revivedAt = t; m.tries = 0; note(`reviving dead ${name}`); attempt(name); } continue; }
      if (m.state !== 'up') continue;
      const p = probes[name]; if (!p) continue;
      const v = progressVal(name);
      if (v !== m.lastVal && v != null) { if (m.staleFlag && p.reconnect && m.reconnects) note(`${name} progressing again after ${m.reconnects} reconnect(s)`);
        m.lastVal = v; m.lastProgress = t; m.staleFlag = false; m.reconnects = 0; m.nextReconnectAt = 0; m.noExitNoted = false; continue; }
      const age = t - (m.lastProgress || t);
      if (age > p.staleMs) { stale.push(`${name} ${Math.round(age / 60e3)}m`); if (!m.staleFlag) { m.staleFlag = true; note(`${name} no progress for ${Math.round(age / 60e3)} min (probe ${p.metric || p.ts})`); } }
      if (p.reconnect && age > p.staleMs && t >= (m.nextReconnectAt || 0)) {
        m.reconnects = (m.reconnects || 0) + 1; sup.reconnects = (sup.reconnects || 0) + 1;
        const gap = Math.min(RECONNECT_MAX_GAP_MS, p.staleMs * 2 ** (m.reconnects - 1)); m.nextReconnectAt = t + gap;
        let r; try { r = reconnect(name, `supervisor: no progress ${Math.round(age / 60e3)} min`); } catch (e) { r = 'error ' + String(e && e.message || e).slice(0, 80); }
        note(`${name} stale ${Math.round(age / 60e3)} min -> reconnect its websocket only (#${m.reconnects}: ${r}); next try in ${Math.round(gap / 60e3)} min`);
      }
      if (p.reconnect && age > 2 * p.staleMs && mainFeedAlive(t)) {
        if (!m.noExitNoted) { m.noExitNoted = true; note(`${name} stale ${Math.round(age / 60e3)} min but main feed alive -> no process restart (websocket reconnect with backoff)`); }
        continue;
      }
      if (age > 2 * p.staleMs) {
        const st = ld(); st.exits = (st.exits || []).filter((x) => t - x < 3600e3);
        if (st.exits.length < MAX_EXITS_PER_H) { st.exits.push(t); sv(st); sup.selfExits++; note(`${name} stale ${Math.round(age / 60e3)} min -> exiting for systemd restart`); try { C.writeHealth(); } catch {} exit(1); return; }
        if (!m.exitCapNoted) { m.exitCapNoted = true; note(`${name} stale but self-restart cap (${MAX_EXITS_PER_H}/h) reached - health FAIL`); }
      }
    }
    sup.deadModules = dead; sup.stale = stale; sup.ok = !dead.length && !stale.length && !(sup.selfcheck && !sup.selfcheck.ok); sup.checkedAt = C.times(t).utc;
  }
  function selfCheck() {
    const fails = [];
    for (const [name, m] of mods) if (m.state !== 'up') fails.push(`${name}:${m.state}`);
    try { C.db.exec('CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)'); C.db.exec('BEGIN IMMEDIATE'); C.db.prepare('INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)').run('selfcheck', C.times(now()).utc); C.db.exec('COMMIT'); }
    catch (e) { try { C.db.exec('ROLLBACK'); } catch {} fails.push(`db-write:${String(e.message).slice(0, 60)}`); }
    if (mods.has('pumpchain') && !(C.src('pumpchain').trades > 0)) fails.push('pumpchain:no-trades');
    if (mods.has('candles') && !(C.src('candles').candlesWritten > 0)) fails.push('candles:no-writes');
    sup.selfcheck = { at: C.times(now()).utc, ok: !fails.length, fails }; note(`self-check ${fails.length ? 'FAIL ' + fails.join(', ') : 'ok'}`);
    return sup.selfcheck;
  }
  return { startAll, check, selfCheck, mods, attempt };
}
module.exports = { createSupervisor, PROBES, busy, tracked };
