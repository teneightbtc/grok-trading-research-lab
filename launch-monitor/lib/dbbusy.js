'use strict';
// 2026-10-30 lock-storm guard for the monitor's launches.db connection (approved MONITOR proposal "lower the busy_timeout";
// lockfix-1028/DEPLOY.md: "the monitor's synchronous busy_timeout of 8 s per write amplifies any long lock into >60 s event-loop
// stalls and watchdog kills -> consider a shorter busy_timeout with async retry").
//  - normal: busy_timeout = normalMs (monitor: 2000 ms, was 8000). A single blocked write costs at most ~2 s of event loop.
//  - storm: the first write that still fails after normalMs proves another connection has held the lock for >= normalMs. For the next
//    holdMs (extended by every further busy error) busy_timeout drops to stormMs (50 ms), so N stacked writes cost N x 50 ms instead of
//    N x 8 s. A timer probes BEGIN IMMEDIATE/ROLLBACK every probeMs (only after holdMs passed) and restores normalMs as soon as the lock is free.
//  - retry queue: callers that must not lose a write (lib/common.js recordLaunch / recordEvent / setNameSymbol) enqueue a closure on a busy
//    error. The queue drains (time-budgeted per tick) once the lock is free. Every queued item is also appended (sync) to a write-ahead
//    file; it is truncated when the queue is empty, and items left in it by a crash/kill are replayed at the next start (replay = DB only,
//    no bus events). Overflow beyond maxQueue stays in the file only (counted), never silently dropped.
const fs = require('fs');
const BUSY_RE = /database is locked|database table is locked|database is busy|SQLITE_BUSY/i;
const isBusy = (e) => !!e && (BUSY_RE.test(String(e.message || e)) || ((Number(e.errcode) & 0xff) === 5));
function create(db, { normalMs = 2000, stormMs = 50, holdMs = 5000, probeMs = 1000, maxQueue = 20000, drainBudgetMs = 50, walFile = null,
  now = () => Date.now(), timers = true, log = () => {}, wrap = true, replayFn = null } = {}) {
  const S = { normalMs, stormMs, storm: false, storms: 0, busy: 0, lastBusyAt: null, stormSince: null, stormMsTotal: 0, queued: 0, retried: 0, retriedOk: 0,
    retryFailed: 0, overflow: 0, pendingFile: 0, queue: 0, maxQueue: 0, replayed: 0, replayFailed: 0, lastError: null };
  const q = []; let until = 0, cur = null; const iso = (t) => new Date(t).toISOString();
  const setTimeoutMs = (ms) => { if (cur === ms) return; try { origExec(`PRAGMA busy_timeout=${ms}`); cur = ms; } catch (e) { S.lastError = String(e.message).slice(0, 160); } };
  const origExec = db.exec.bind(db), origPrepare = db.prepare.bind(db);
  function enterStorm() { const t = now(); until = t + holdMs; if (!S.storm) { S.storm = true; S.storms++; S.stormSince = iso(t); setTimeoutMs(stormMs); log(`[dbbusy] lock held >= ${normalMs} ms -> storm mode (busy_timeout ${stormMs} ms) until the lock frees`); } }
  function exitStorm() { if (!S.storm) return; const t = now(); S.stormMsTotal += t - Date.parse(S.stormSince); S.storm = false; S.stormSince = null; setTimeoutMs(normalMs); log(`[dbbusy] lock free -> busy_timeout ${normalMs} ms (queue ${q.length})`); }
  function note(e) { if (!isBusy(e)) return false; S.busy++; S.lastBusyAt = iso(now()); enterStorm(); return true; }
  const W = { append(it) { if (!walFile) return; try { fs.appendFileSync(walFile, JSON.stringify(it) + '\n'); } catch (e) { S.lastError = 'wal: ' + String(e.message).slice(0, 140); } },
    clear() { if (!walFile) return; try { if (fs.existsSync(walFile) && fs.statSync(walFile).size) fs.truncateSync(walFile, 0); } catch {} } };
  /** queue a write for retry. kind + data must be JSON-serialisable (replayed after a crash via replayFn); fn runs the live retry. */
  function enqueue(kind, data, fn) { const it = { kind, data, t: now() }; W.append(it); S.queued++;
    if (q.length >= maxQueue) { S.overflow++; S.pendingFile = 1; S.lastError = `queue full (${maxQueue}); item kept in ${walFile || 'NO FILE'} (replayed when the queue empties)`; return false; }
    q.push({ ...it, fn }); S.queue = q.length; if (q.length > S.maxQueue) S.maxQueue = q.length; return true; }
  function drain() {
    if (S.storm) return 0; if (!q.length) { idle(); return 0; } const t0 = Date.now(); let n = 0;
    while (q.length && Date.now() - t0 < drainBudgetMs) { const it = q[0]; S.retried++;
      try { it.fn(); q.shift(); S.retriedOk++; n++; } catch (e) { if (note(e)) break; q.shift(); S.retryFailed++; S.lastError = `${it.kind}: ${String(e.message).slice(0, 140)}`; log(`[dbbusy] retry ${it.kind} failed (not busy): ${e.message}`); } }
    S.queue = q.length; if (!q.length) idle(); return n;
  }
  // queue empty: items that exist only in the file (overflow, or left busy by a start-up replay) are replayed (DB only); else the file is cleared
  function idle() { if (S.pendingFile && replayFn) { S.pendingFile = 0; replay(replayFn); } else if (!S.pendingFile) W.clear(); }
  function probe() { if (!S.storm || now() < until) return; if (db.isTransaction) return;
    try { origExec('BEGIN IMMEDIATE'); origExec('ROLLBACK'); exitStorm(); } catch (e) { try { if (db.isTransaction) origExec('ROLLBACK'); } catch {} if (isBusy(e)) until = now() + probeMs; else S.lastError = String(e.message).slice(0, 160); } }
  function tick() { try { probe(); drain(); } catch (e) { S.lastError = String(e.message).slice(0, 160); } }
  /** replay items a crashed/killed process left in walFile (DB writes only). replayFn(kind, data) */
  function replay(replayFn) { if (!walFile || !fs.existsSync(walFile)) return 0; if (q.length) return 0; // live items are in the file too: replay only when idle
    let lines = []; const f = walFile + '.replay';
    try { fs.renameSync(walFile, f); lines = fs.readFileSync(f, 'utf8').split('\n').filter(Boolean); } catch (e) { S.lastError = 'replay: ' + String(e.message).slice(0, 140); return 0; }
    let left = [], ok = 0;
    for (let i = 0; i < lines.length; i++) { let it; try { it = JSON.parse(lines[i]); } catch { S.replayFailed++; continue; }
      try { replayFn(it.kind, it.data); S.replayed++; ok++; } catch (e) { if (isBusy(e)) { left = lines.slice(i); S.busy++; S.lastBusyAt = iso(now()); enterStorm(); break; } S.replayFailed++; S.lastError = `replay ${it.kind}: ${String(e.message).slice(0, 140)}`; } }
    if (left.length) { try { fs.appendFileSync(walFile, left.join('\n') + '\n'); S.pendingFile = 1; } catch (e) { S.lastError = 'replay keep: ' + String(e.message).slice(0, 140); } }
    try { fs.unlinkSync(f); } catch {}
    if (lines.length) log(`[dbbusy] replayed ${ok} queued write(s) from ${walFile} (DB only, no bus events; ${left.length} still busy, kept for a later replay; ${S.replayFailed} unparsable/failed in total)`);
    return ok; }
  if (wrap) { // every statement/exec on this connection reports busy errors (no change to results or throws)
    const M = ['run', 'get', 'all', 'iterate'];
    db.prepare = function prepare(sql, ...r) { const st = origPrepare(sql, ...r);
      for (const m of M) { const f = st[m]; if (typeof f !== 'function') continue; const b = f.bind(st); st[m] = function (...a) { try { return b(...a); } catch (e) { note(e); throw e; } }; }
      return st; };
    db.exec = function exec(sql) { try { return origExec(sql); } catch (e) { note(e); throw e; } };
  }
  setTimeoutMs(normalMs);
  let iv = null; if (timers) { iv = setInterval(tick, probeMs); iv.unref?.(); }
  return { st: S, isBusy, note, enqueue, drain, probe, tick, replay, stop: () => clearInterval(iv), get queue() { return q.length; } };
}
module.exports = { create, isBusy };
