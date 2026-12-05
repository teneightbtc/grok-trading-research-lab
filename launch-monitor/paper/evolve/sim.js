'use strict';
// PAPER-ONLY strategy-evolution harness: candle replay of one strategy on one trade with the paper trader's fill model.
// Pure (no I/O). Strategy semantics = paper/lib.js step() (the same state machine the live paper trader runs).
// Fill model (paper/strategies.json fill + quotes):
//   - x (the strategy's multiple: TP / trail / stop / time-stop levels) is measured against the RAW entry price E = entry close (fee
//     excluded), exactly like live paper: trader.js sets entry_px = quoteIn * (1 - fee) / tokens (impact-included, fee-excluded) and
//     triggers on x = mid / entry_px. Realised mult = sum(frac * exitPrice / E) * (1 - fee)^2 = proceeds / cost with the fee charged on
//     both sides, same as live (cost_sol is the full spend incl. the buy fee, proceeds_sol is net of the sell fee).
//     2026-10-19 basis fix: until then E was entryClose / (1 - fee), so in replay a 2x TP needed ~2.06x raw (2.08x for non-SOL quotes)
//     while live fires at 2.0x raw; replay scores written before 19 Oct 2026 used that old basis (see PASS_RULE.md change log).
//   - fee = fill.feePerSide (3 %) + quotes.hopFeePerSide (1 %) for non-SOL quotes.
//   - landing delay ~1 s: an order decided on a bar fills inside that bar (TPs at the TP level, stops at the gapped level below);
//     TP fill timing (checked 2026-10-19): live market-sells ~1 s after the 1 s-polled mid crosses the level (median lag 1.0 s) at
//     the pool price; on 612 live TP fills that realised a mean 1.015x / median 1.009x of the level (raw, fees removed; the polled
//     trigger itself averages 1.039x the level). On the replay candles the close of the crossing bar averages 0.974x of the level and
//     the next bar's close 0.952x (2x TPs, n 363; bars carry no open, so there is no 'next open'). Both bar-close fills would be
//     FURTHER from live than the level, so TPs keep filling at the level (slightly conservative, ~1.5 % below live on average).
//     each attempt fails with fill.failProb (7 %) -> the order fills at the NEXT bar's close instead (one bar ~ the live retry window).
//   - stops gap through: a price-level stop (hard stop / trail / ts-trail / tighten) exits at min(level, bar close) * stopGap.
//     stopGap 0.896 is calibrated on live paper: hard-stop at 0.70x triggered at mean 0.627x (40 live fills, 16-17 Oct).
//     ** Phase 1 D1 (2026-10-21): replaced by default (o.stopModel 'level'). Live checks the stop every second, so it triggers just under the
//     LEVEL, not at the crashed minute close: a price-level stop now fills at min(level, bar high) * stopFill[reason], the factors derived
//     from live paper fills (paper/evolve/calib.js -> calib.json: raw fill / level, e.g. hard-stop 0.890, trail 0.914, ts-trail 0.949 on
//     16-21 Oct). TPs: min(level * tpFill, bar high), tpFill = live raw TP fill / level (calib.json; legacy = at the level).
//     The old min(level, close) * 0.896 (which also double-counted the gap) stays available as o.stopModel 'legacy'. **
//   - decision-at-close exits (time-stop, early-stop, time-exit, hard-cap) fill at the bar close.
//     ** Phase 1 D1 early cut: live checks earlyStop every second inside [from, to] min. Replay: (1) with trade ticks (t.ticks from
//     trades_v2.db, pump.fun PumpSwap SOL pools) the cut is evaluated on the trade prices from entry + from min to entry + to min and fills
//     at the first trade >= 1 s later; (2) otherwise the closest proxy: the first check is the close of bar 'from' (as before) and the later
//     bars wholly inside the window are checked on their LOW, filling at min(below, high) * stopFill['early-stop'] (live intrabar crossings
//     fill at 0.947 of the 1.1x level). o.esModel 'legacy' = old close-only check. **
//   - Phase 1: a trade still holding when its bars end while entry + horizon is still in the future (t.asOf) is OPEN: not scored
//     (sim -> {open: true}); one whose data ended earlier (coin quiet / engine candles stop ~24 h after launch) is marked at the last close
//     ('end-of-data') as before.
//   - buy failure: entry retried on the next bar (entry = that bar's close), given up after entryGiveUpMs (2 bars).
const L = require('../lib');
const PRICE_STOPS = new Set(['hard-stop', 'trail', 'ts-trail', 'override-tighten']);
function rng(seed) { let x = (seed >>> 0) || 0x9e3779b9; return () => { x ^= x << 13; x >>>= 0; x ^= x >>> 17; x ^= x << 5; x >>>= 0; return x / 4294967296; }; }
/** s = strategy params; t = {entryBar:[t,h,l,c], bars:[[t,h,l,c],...] after entry, fee}; o = {failProb, stopGap, seed}
 *  -> {mult, maxX, reason, nofill} */
// Phase 1 default stop-fill factors (raw fill / level on live paper fills 16-21 Oct 2026, paper/evolve/calib.js); replay.js loads calib.json
const STOP_FILL = { 'hard-stop': 0.89, trail: 0.914, 'ts-trail': 0.949, 'override-tighten': 0.91, 'early-stop': 0.947 };
// trade-tick early cut: first trade price < below*E inside [Et + from, Et + to] (with the price AT Et + from as the first check) -> fill at the
// first trade >= 1 s after the trigger (live landing delay), else the trigger price. -> {ms, px} | null (no cut) | undefined (no usable ticks)
function tickEarlyCut(es, ticks, E, Et) {
  const a = Et + es.from * 6e4, b = Et + es.to * 6e4; if (!ticks || !ticks.length || ticks[0][0] > a || ticks[ticks.length - 1][0] < a - 60e3) return undefined;
  let j = 0; while (j + 1 < ticks.length && ticks[j + 1][0] <= a) j++;
  let trig = ticks[j][1] < es.below * E ? { ms: a, i: j } : null;
  if (!trig) for (let i = j + 1; i < ticks.length && ticks[i][0] <= b; i++) if (ticks[i][1] < es.below * E) { trig = { ms: ticks[i][0], i }; break; }
  if (!trig) return null; let f = trig.i; while (f + 1 < ticks.length && ticks[f][0] < trig.ms + 1000) f++;
  return { ms: trig.ms, px: ticks[f][0] >= trig.ms + 1000 ? ticks[f][1] : ticks[trig.i][1] };
}
function simOnce(s, t, o, R) {
  const fee = t.fee, fail = o.failProb ?? 0.07, gap = o.stopGap ?? 0.896, legacy = o.stopModel === 'legacy', SF = { ...STOP_FILL, ...(o.stopFill || {}) };
  let i0 = -1, entryC = t.entryBar[3];
  while (R() < fail) { i0++; if (i0 >= 2 || i0 >= t.bars.length) return { nofill: true }; entryC = t.bars[i0][3]; }
  const E = entryC, B = t.bars.slice(i0 + 1), t0 = i0 < 0 ? t.entryBar[0] : t.bars[i0][0];
  const st = L.newState(); let got = 0, pend = [], reason = null;
  const k2 = (1 - fee) * (1 - fee); // buy fee + sell fee (realised mult = proceeds / cost, as live)
  const fillAt = (frac, px) => { got += frac * (px / E) * k2; L.onFilled(st, frac); };
  const es = s.earlyStop, esLegacy = o.esModel === 'legacy';
  const tk = es && !esLegacy ? tickEarlyCut(es, t.ticks, E, t0 + 60e3) : undefined; // entry = close of the entry bar = t0 + 60 s
  const sx = tk !== undefined ? { ...s, earlyStop: undefined } : s; // tick path decides the early cut itself
  // B9 follow-up (21 Oct): tick-entry trades (t.entryTick) fill an exitAtMin time exit at the trade price 1 s after entry + exitAtMin (live sells
  // at exactly that moment), when the ticks reach it; otherwise at the bar close as before.
  let tExitPx = null; if (t.entryTick && s.exitAtMin != null && t.ticks && i0 < 0) { const T = t0 + 60e3 + s.exitAtMin * 6e4 + 1000, tt = t.ticks;
    if (tt.length && tt[tt.length - 1][0] >= T - 1000) { for (const x of tt) { if (x[0] <= T) tExitPx = x[1]; else break; } } }
  // 30 Oct 2026 chan_a both-upgrade (s.bothUpgrade): live sets st.d5 when the second ChanA call arrives while the position is held (only calls
  // AFTER the entry: secondOffS > 0; a coin already 'both' at the entry never upgrades). Replay: the call time = chan_a first-seen (alertMs) +
  // landing (1 s, as data.js) + secondOffS; st.d5 is set before the first bar that closes after it, so from that bar on lib.step runs
  // s.bothUpgrade (the call bar's own high/low is checked with the upgraded rules: up to < 1 bar of intrabar look-ahead on that one bar).
  const secAt = s.bothUpgrade && t.secondOffS > 0 && Number.isFinite(t.alertMs) ? t.alertMs + (o.landMs ?? 1000) + t.secondOffS * 1e3 : null;
  for (let i = 0; i < B.length; i++) {
    const [k, h, l, c] = B[i];
    for (const p of pend) fillAt(p.frac, c); pend = [];
    if (st.left <= 1e-9) break;
    if (secAt != null && !st.d5 && !st.done && secAt < k + 60e3) { const x = (i > 0 ? B[i - 1][3] : E) / E; st.d5 = { at: secAt, x0: x, p2: x }; }
    if (tk && !st.done && st.tpi === 0 && tk.ms < k + 60e3) { // tick early cut inside this bar
      const f = +(st.left - st.pend).toFixed(12); st.pend += f; st.done = true; reason = 'early-stop';
      if (f > 1e-9) { if (R() < fail && i + 1 < B.length) pend.push({ frac: f }); else fillAt(f, tk.px); } continue; }
    const mins = (k - t0) / 6e4, inside = es && !esLegacy && tk === undefined && mins > es.from && mins <= es.to;
    const A = L.step(sx, st, mins, { h: h / E, l: l / E, c: c / E, ...(inside ? { esx: l / E } : {}) });
    for (const a of A) {
      reason = a.reason;
      let px;
      if (/^tp/.test(a.reason)) { const lv = +a.reason.slice(2, -1) * E, tf = !legacy && o.tpModel === 'tick' ? tickCross(t, k, lv, +1) : null;
        // options tried 21 Oct and left OFF (worse vs live): o.tpModel 'tick' (first trade >= level + 1 s; first_alert TP fills -2.4 -> -3.9 pts) and 'open' (gap-up bar fills at the bar open; lane1 +7.0 -> +8.4)
        const gu = !legacy && o.tpModel === 'open' && l > lv && B[i][4] > 0 ? Math.max(lv, B[i][4]) * (o.tpFill ?? 1) : null;
        px = tf ?? gu ?? Math.max(l, Math.min(h, lv * (legacy ? 1 : o.tpFill ?? 1))); }
      else if (PRICE_STOPS.has(a.reason)) { const lv = stopLevel(s, st, a.reason) * E, f = SF[a.reason] ?? SF['hard-stop'];
        if (legacy) px = Math.min(lv, c) * gap;
        else if (h < lv && o.gapModel !== 'high') px = gapFill(t, k, lv, B[i][4], f); // gap-down bar: the whole bar is below the stop
        else px = Math.min(lv, h) * f; }
      else if (a.reason === 'early-stop' && inside) px = Math.min(es.below * E, h) * SF['early-stop'];
      else if (a.reason === 'time-exit' && tExitPx) px = tExitPx;
      else px = c;
      if (o.trace) o.trace.push({ reason: a.reason, x: px / E, lvl: PRICE_STOPS.has(a.reason) ? stopLevel(s, st, a.reason) : null, h: h / E, l: l / E, c: c / E, pc: (i > 0 ? B[i - 1][3] : E) / E, k, mins });
      if (R() < fail && i + 1 < B.length) pend.push(a); else fillAt(a.frac, px);
    }
    if (st.left <= 1e-9) break;
  }
  if (st.left > 1e-9) { const lastT = B.length ? B[B.length - 1][0] : t0;
    if (t.asOf && o.hzMs && t.entryT + o.hzMs > t.asOf) return { open: true, lastT }; // still running (its cap is in the future): open, not scored
    const lc = B.length ? B[B.length - 1][3] : entryC; got += st.left * (lc / E) * k2; reason = reason || 'end-of-data'; }
  return { mult: got, maxX: st.maxX, reason };
}
// Follow-up 21 Oct 2026 (stop gaps): a bar whose HIGH is below the stop level means the price gapped through the stop between bars. The old
// min(level, high) * factor then filled at the gapped bar's high * 0.89 (on 55 live hard stops in such bars: replay 0.290x vs live 0.544x raw,
// -25 pts per stop; normal bars matched, -0.1). Now: with trade ticks covering the gap, the first trade at/below the level (from the start of
// the previous bar) and then the first trade >= 1 s later (live landing; -2.6 pts on 43 such stops); else the bar OPEN * factor (+4.8 on 55).
// TP fill on trade ticks (follow-up 21 Oct 2026): where ticks cover the bar, the first trade at/above the level inside the bar, then the first
// trade >= 1 s later (live sells ~1 s after its 1 s poll crosses the level); null when the ticks do not cover it (-> level * tpFill)
function tickCross(t, k, lv, dir) { const T = t.ticks; if (!T || !T.length || T[0][0] > k || T[T.length - 1][0] < k + 60e3) return null;
  const i = T.findIndex((x) => x[0] >= k && x[0] < k + 60e3 && (dir > 0 ? x[1] >= lv : x[1] <= lv)); if (i < 0) return null;
  let j = i; while (j + 1 < T.length && T[j][0] < T[i][0] + 1000) j++; return T[j][1]; }
function gapFill(t, k, lv, open, f) {
  const T = t.ticks; if (T && T.length && T[0][0] <= k - 60e3 && T[T.length - 1][0] >= k) {
    const i = T.findIndex((x) => x[0] >= k - 60e3 && x[1] <= lv); if (i >= 0 && T[i][0] < k + 60e3) { let j = i; while (j + 1 < T.length && T[j][0] < T[i][0] + 1000) j++; return T[j][1]; } }
  return open > 0 ? Math.min(lv, open) * f : lv * f; }
// level of the stop that just fired (recomputed from the state the way lib.step does; peak is not yet updated on the exit bar)
function stopLevel(s, st, why) {
  if (s.bothUpgrade) s = st.d5 ? s.bothUpgrade : { ...s, d5Hold: undefined, bothUpgrade: undefined }; // 30 Oct 2026: same switch as lib.step
  // Oct 21 measurement fixes: the d5Hold branch must come first. It used to sit after the plain hard-stop branch and was unreachable, so a
  // chan_a_hold hard-stop (chan_a_hold has no s.stopX) got an undefined level. lib.step fires 'hard-stop' for d5Hold at d5Hold.stopX.
  if (why === 'hard-stop' && s.d5Hold && st.d5) return s.d5Hold.stopX;
  if (why === 'hard-stop') return s.stopX;
  if (why === 'trail') return st.peak * (1 - L.trailPct(s.trail.steps, st.peak));
  if (why === 'ts-trail') return st.peak * (1 - s.trail.armAfterTs);
  return st.peak * 0.85;
}
/** Monte-Carlo average over `runs` seeds (failure draws) -> {mult, maxX, reason (modal), nofillRate} */
function sim(s, t, o = {}) {
 const runs = o.runs || 12, R = rng((o.seed || 1) ^ hash(t.key || '')); let m = 0, n = 0, nf = 0, mx = 1, op = 0; const rs = {};
  for (let k = 0; k < runs; k++) { const r = simOnce(s, t, o, R); if (r.nofill) { nf++; continue; } if (r.open) { op++; continue; } m += r.mult; n++; mx = Math.max(mx, r.maxX); rs[r.reason] = (rs[r.reason] || 0) + 1; }
  if (op) return { mult: null, open: true, nofillRate: nf / runs };
  return n ? { mult: m / n, maxX: mx, reason: Object.entries(rs).sort((a, b) => b[1] - a[1])[0][0], nofillRate: nf / runs } : { mult: null, nofillRate: 1 };
}
function hash(str) { let h = 2166136261; for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); } return h >>> 0; }
module.exports = { stopLevel, sim, simOnce, rng, hash, tickEarlyCut, gapFill, STOP_FILL };
