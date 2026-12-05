'use strict';
// Event-loop stall watchdog + clock-jump detection.
// Main thread writes a monotonic heartbeat into shared memory every 1 s. A worker thread (own event loop)
// SIGKILLs the process if the heartbeat is stale for > STALL_MS of *monotonic* time -> supervisor restarts it.
// VM/box suspends freeze the monotonic clock too, so they don't trip it; they show up as a wall-clock jump,
// which emits 'clock-jump' so websockets reconnect immediately.
const { Worker } = require('worker_threads');
const C = require('./common');
const STALL_MS = Number(process.env.STALL_MS || 60000);
module.exports = function startWatchdog() {
  const sab = new SharedArrayBuffer(16), hb = new BigInt64Array(sab);
  const mono = () => BigInt(Math.round(performance.now()));
  hb[0] = mono();
  let lastWall = Date.now(), lastMono = performance.now();
  setInterval(() => {
    Atomics.store(hb, 0, mono());
    const w = Date.now(), m = performance.now(), jump = (w - lastWall) - (m - lastMono);
    if (Math.abs(jump) > 15000) { C.log(`clock jump ${Math.round(jump / 1000)}s (box suspend?) -> reconnect sockets`); C.health.clockJumps = (C.health.clockJumps || 0) + 1; C.health.lastClockJump = C.times().utc; C.bus.emit('clock-jump', jump); }
    if (m - lastMono > 10000) { C.health.lastLoopLagMs = Math.round(m - lastMono); C.health.lastLoopLagAt = C.times().utc; } // value is sticky: read with lastLoopLagAt
    lastWall = w; lastMono = m;
  }, 1000).unref?.();
  const code = `const { workerData } = require('worker_threads'); const hb = new BigInt64Array(workerData.sab);
    setInterval(() => { const age = Math.round(performance.timeOrigin + performance.now() - workerData.origin) - Number(Atomics.load(hb, 0));
      if (age > workerData.stall) { require('fs').appendFileSync(workerData.log, new Date().toISOString() + ' WATCHDOG: event loop stalled ' + age + 'ms; killing for supervisor restart\\n'); process.kill(process.pid, 'SIGKILL'); } }, 5000);`;
  // worker's performance.now() has a different origin; align via timeOrigin
  const w = new Worker(code, { eval: true, workerData: { sab, stall: STALL_MS, origin: performance.timeOrigin, log: require('path').join(C.ROOT, 'logs', 'supervisor.log') } });
  w.unref(); w.on('error', (e) => C.log('watchdog worker error', e.message));
};
