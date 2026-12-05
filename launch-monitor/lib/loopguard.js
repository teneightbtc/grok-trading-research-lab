'use strict';
// 2026-10-31 (dexscreener-grad stall): the candles DexScreener loop (setInterval + dsBusy flag, no stuck guard) wedged at 00:50:33Z with
// dsBusy=true after one await inside pollDs never settled (AbortSignal.timeout did not end it; same class as the 10-11 'fetch body /
// hostguard wait that never settles' Throttle hang). No post-grad DexScreener candle for 2h+ until a restart.
//  - deadline(p, ms, label): hard timer race around ONE await (does not cancel p, only stops waiting for it)
//  - singleFlight(run, { stuckMs }): non-overlapping loop runner; a run older than stuckMs is abandoned (generation bump: the old run's
//    gen() checks return false so it stops at its next boundary) and a new run starts. State in st for health.json.
function deadline(p, ms, label = 'op') {
  let t; const to = new Promise((_, rej) => { t = setTimeout(() => rej(Object.assign(new Error(`${label} deadline ${ms}ms`), { deadline: true })), ms); });
  return Promise.race([Promise.resolve(p), to]).finally(() => clearTimeout(t));
}
function singleFlight(run, { stuckMs = 600e3, now = Date.now, onStuck = () => {}, onError = () => {} } = {}) {
  const st = { busy: false, since: null, gen: 0, runs: 0, ok: 0, errors: 0, stuckResets: 0, lastMs: null, lastStuck: null };
  async function tick() {
    const t = now();
    if (st.busy) { if (t - st.since <= stuckMs) return false; st.stuckResets++; st.lastStuck = { since: new Date(st.since).toISOString(), ageMs: t - st.since }; try { onStuck(st); } catch {} }
    const my = ++st.gen; st.busy = true; st.since = t; st.runs++;
    const alive = () => my === st.gen;
    try { await run(alive); if (alive()) st.ok++; } catch (e) { if (alive()) { st.errors++; try { onError(e); } catch {} } }
    finally { if (alive()) { st.busy = false; st.lastMs = now() - t; } }
    return true;
  }
  return { tick, st };
}
module.exports = { deadline, singleFlight };
