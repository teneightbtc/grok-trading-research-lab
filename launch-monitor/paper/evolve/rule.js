'use strict';
// PAPER-ONLY evolve promotion rule. Pure, no I/O. Since Phase 2 (21 Oct 2026) promotion uses pairedTest() below; promoteOk() (2026-10-19 rule) is
// kept for the report only ('old rule').
// A variant is promoted into paper in a lane when, in that lane:
//   - >= C.minTrades replay trades (all days),
//   - >= C.minHoldoutDays holdout days in the lane,
//   - holdout mean > the m3_exit control's holdout mean.
// The mean-without-top-3 is REPORTED only (memecoin returns come from a few big runners; it no longer blocks promotion). The luck guard is
// the larger sample instead (80 trades / 3 holdout days, was 40 / 2 with an ex-top3 condition).
const C = { minTrades: 80, minHoldoutDays: 3 };
// Phase 1 (2026-10-21, user-approved plan): AUTOMATIC PROMOTIONS PAUSED until Phase 2 (paired coin-by-coin promotion + demotion rule).
// evolve.js still generates, backtests, scores and reports every variant and lists the variants that WOULD pass promoteOk ("would promote"),
// but changes no variant's status or lanes. Existing paper variants keep trading; flag rules are unchanged. Set to true only by a user decision.
// Phase 2 (21 Oct 2026, user-approved): promotions back ON under the paired rule below, the per-lane/per-type B9 gate and the 8-variant cap.
const AUTO_PROMOTE = true;
/** s, b = {all:{n,mean}, hold:{n,mean,mean_ex_top3}} for variant / m3_exit in one lane; holdDays = number of holdout days in the lane */
function promoteOk(s, b, holdDays, c = C) {
  if (!s?.hold?.n || !b?.hold?.n) return false;
  return s.all.n >= c.minTrades && (holdDays || 0) >= c.minHoldoutDays && s.hold.mean > b.hold.mean;
}
const describe = (c = C, base = 'm3_exit') => `>= ${c.minTrades} replay trades, >= ${c.minHoldoutDays} holdout days, holdout mean > ${base} holdout mean (ex-top3 reported only, not a condition)`;
// Follow-up 21 Oct 2026 (B9 gate, user-approved): promotion AND demotion are OFF in a lane until replay matches live there: the B9 check
// (replay.js --check --gate -> paper/evolve/b9gate.json) must show |replay - live| < B9_MAX_GAP_PTS points (strictly, since follow-up 2) for steady on the same coins
// (lanes without live steady rows: the mean gap of the lane's strategies). A lane missing from the gate file counts as CLOSED. Phase 2's
// promotion and demotion rules must call laneOpen() too. Flags (recommendation only, live paper data, user decides) are not demotions and are
// unchanged.
const B9_MAX_GAP_PTS = 3;
// Dobby fixes (21 Oct 2026): run.sh refreshes the gate (replay.js --check --gate) before every evolve run; a gate file older than GATE_MAX_AGE_H
// (2 days) or missing counts as CLOSED everywhere. A type is open only with >= GATE_MIN_COINS distinct live coins (replay.js), and chan_a_both
// live rows are built exactly as evolve.js builds them (replay.js addChanABothLive).
const GATE_MAX_AGE_H = 48, GATE_MIN_COINS = 100;
const gateFresh = (gate, nowMs = Date.now()) => !!(gate && gate.updated && Number.isFinite(Date.parse(gate.updated)) && nowMs - Date.parse(gate.updated) <= GATE_MAX_AGE_H * 3600e3 && nowMs >= Date.parse(gate.updated) - 600e3);
// Follow-up 2 (21 Oct 2026, user-approved): the gate is per lane AND per strategy type. A variant may be promoted/demoted in a lane only when the
// lane is open AND its type is open there: every strategy of that type with >= 30 live rows in the lane, and the n-weighted pooled gap of the
// type, under B9_MAX_GAP_PTS (strictly). A type with no live strategies in the lane is CLOSED (its gap cannot be checked).
// Types: 'time' = pure time exit (exitAtMin, no TP/stop/trail: m3_exit, evo_m5 ...); 'hardstop' = has a hard stop (stopX; steady);
// 'nostop' = everything else (moonshot, early_out, moonshot_trail, moon-bags, A7 main bag and twin: no hard stop).
function strategyType(p) { if (!p) return 'nostop'; if (p.stopX != null || p.d5Hold?.stopX != null) return 'hardstop';
  if (p.exitAtMin != null && !(p.tps && p.tps.length) && !p.trail && !p.timeStop && !p.earlyStop) return 'time'; return 'nostop'; }
const laneOpen = (gate, lane, params) => { const g = gate && gate.lanes && gate.lanes[lane]; if (!g || g.open !== true) return false;
  if (params === undefined) return true; const ty = g.types && g.types[strategyType(params)]; return !!(ty && ty.open === true); };
// ---- Phase 2 (21 Oct 2026, user-approved; replaces promoteOk for promotion, adds D3 demotion) ----
// PAIRED RULE, per lane: compare the variant coin by coin with m3_exit on the SAME coins (same alert key, replay fill model), using only coins
// from Dubai days strictly AFTER the variant's creation day (v.origin): those days were never seen when it was generated (out of sample).
// d_i = mult(variant) - mult(m3_exit). PASS when all of:
//   1. sample: >= P2.minPairs paired coins and >= P2.minDays post-creation days;
//   2. (since the Dobby fixes, 21 Oct) day-clustered t-interval of the pooled mean d, df = days - 1, Bonferroni-adjusted over the run's m tests:
//      CI low > 0 (the day-block bootstrap is kept as info, ci_boot); see pairedTest below;
//   3. same sign on most days: the day's mean d > 0 on >= P2.minDayShare (60%) of the post-creation days;
//   4. the variant's own mean mult on those coins > P2.minMean (1.00).
// Anything that does not pass is 'exploring'. The mean d without the variant's best 3 coins is INFO ONLY for every strategy type (the user
// does not want top trades excluded; this departs from the Phase 1 plan, which had it as a check for time-exit strategies).
// D3 (user-approved 21 Oct 2026, replaces the earlier D3 draft; run on every evolve run = daily), per paper variant and lane, d3Lane() below:
//   - a variant that entered paper in a lane without passing the promotion rule is 'exploring' there and keeps paper trading for up to
//     P2.exploreDays (21) days from the time it entered paper in that lane (v.promoted[lane]);
//   - it becomes 'proven' when it passes the promotion test (pairedTest) in that lane with the lane AND type B9 gate open;
//   - EARLY STOP only when clearly worse: the paired CI vs m3_exit is wholly below 0 (ci[1] < 0) using the fixed test (>= P2.demoteMinPairs
//     coins over >= P2.demoteMinDays (7) finished eligible days, day-clustered t-interval with the Bonferroni margin), with the gate open ->
//     'demoted'. This applies to exploring and proven lanes alike;
//   - at 21 days, an exploring lane that still has not passed -> 'expired-unproven'. The clock runs while the gate is closed; a closed gate
//     blocks both promotion ('proven') and early demotion, never the expiry;
//   - 'demoted' / 'expired-unproven' only stop NEW paper entries in that lane (the trader keeps every variant's params, so open positions run
//     to their exit). Nothing is deleted (code, registry history, trades). Exploring paper variants count toward the 8-variant cap.
//   - D5 (chan_a_dd, chan_a_hold, chan_a_dd_leg) and A7 (a7_*) strategies are excluded (EXCLUDED_D3; they keep their pre-registered reviews).
const P2 = { minPairs: 80, minDays: 7, demoteMinPairs: 80, demoteMinDays: 7, exploreDays: 21, draws: 2000, ci: 0.95, minDayShare: 0.6, minMean: 1.0, seed: 12345, alpha: 0.05 }; // alpha: family-wise, Bonferroni over m tests per run (Dobby fix 21 Oct)
function rngP(seed) { let x = seed >>> 0 || 1; return () => { x ^= x << 13; x >>>= 0; x ^= x >>> 17; x ^= x << 5; x >>>= 0; return x / 4294967296; }; }
const hashS = (s) => { let h = 2166136261; for (const ch of String(s)) h = Math.imul(h ^ ch.charCodeAt(0), 16777619) >>> 0; return h; };
const r4 = (x) => (x == null || !isFinite(x) ? null : +x.toFixed(4));
/** vRows/bRows: [{key, day, mult}] (replay rows of the variant / m3_exit in one lane); afterDay: 'YYYY-MM-DD' (only days > afterDay) */
// Dobby fixes (21 Oct 2026, within the approved plan):
//  - SELECTION (open-trade bias): a coin counts only if it was entered at or after the variant's eligibility time (fromMs = later of its creation
//    time and Phase 1 go-live), on a FINISHED Dubai day (day < beforeDay = the run date), and entryT + the VARIANT's replay horizon <= asOf
//    (its result is final). Coins failing this are dropped from BOTH sides of the pair (sim.js leaves still-open trades unscored, which would
//    otherwise keep a long-hold variant's quick losers and drop its open runners). sel = { fromMs, beforeDay, hzMs } (string = legacy afterDay).
//  - INTERVAL: day-clustered t-interval (CR1 cluster-robust SE of the coin-weighted mean difference, clusters = Dubai days, df = days - 1)
//    replaces the day-block bootstrap as the decision interval (the bootstrap of 3-6 day blocks is too thin; it is still reported as ci_boot,
//    info only). MULTIPLE TESTING (tuned 21 Oct, Dobby): HOLM within FILTERED families, family-wise alpha 0.05 two-sided. Promotion family =
//    the run's tests that meet every non-CI condition (sample, positive days, mean > 1.00, mean diff > 0) where the lane AND type gate is open
//    (incl. exploring paper lanes that could become proven); demotion family = paper lanes with the gate open, the minimum sample and mean
//    diff < 0. Tests outside a family are never acted on and do not enter it. (Replaced: Bonferroni over all ~200 run tests: critical t 7.7 at
//    7 days - it blocked every early decision; see PASS_RULE.md for the table.) Before this: each side of
//    the interval uses t quantile 1 - P2.alpha / m (family-wise alpha 0.05, one-sided). pass needs ci low > 0; D3 early stop (d3Lane) needs ci high < 0.
function lgam(x) { const g = [676.5203681218851, -1259.1392167224028, 771.32342877765313, -176.61502916214059, 12.507343278686905, -0.13857109526572012, 9.9843695780195716e-6, 1.5056327351493116e-7];
  if (x < 0.5) return Math.log(Math.PI / Math.sin(Math.PI * x)) - lgam(1 - x); x -= 1; let a = 0.99999999999980993; const t = x + 7.5; for (let i = 0; i < 8; i++) a += g[i] / (x + i + 1);
  return 0.5 * Math.log(2 * Math.PI) + (x + 0.5) * Math.log(t) - t + Math.log(a); }
function betacf(a, b, x) { let qab = a + b, qap = a + 1, qam = a - 1, c = 1, d = 1 - qab * x / qap; if (Math.abs(d) < 1e-300) d = 1e-300; d = 1 / d; let h = d;
  for (let m = 1; m <= 300; m++) { const m2 = 2 * m; let aa = m * (b - m) * x / ((qam + m2) * (a + m2)); d = 1 + aa * d; if (Math.abs(d) < 1e-300) d = 1e-300; c = 1 + aa / c; if (Math.abs(c) < 1e-300) c = 1e-300; d = 1 / d; h *= d * c;
    aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2)); d = 1 + aa * d; if (Math.abs(d) < 1e-300) d = 1e-300; c = 1 + aa / c; if (Math.abs(c) < 1e-300) c = 1e-300; d = 1 / d; const del = d * c; h *= del; if (Math.abs(del - 1) < 1e-12) break; }
  return h; }
function ibeta(x, a, b) { if (x <= 0) return 0; if (x >= 1) return 1; const bt = Math.exp(lgam(a + b) - lgam(a) - lgam(b) + a * Math.log(x) + b * Math.log(1 - x));
  return x < (a + 1) / (a + b + 2) ? bt * betacf(a, b, x) / a : 1 - bt * betacf(b, a, 1 - x) / b; }
/** Student t CDF and quantile (p in (0.5, 1)) */
const tcdf = (t, df) => { const x = df / (df + t * t), tail = 0.5 * ibeta(x, df / 2, 0.5); return t >= 0 ? 1 - tail : tail; };
function tinv(p, df) { let lo = 0, hi = 1; while (tcdf(hi, df) < p && hi < 1e9) hi *= 2; for (let i = 0; i < 200; i++) { const mid = (lo + hi) / 2; if (tcdf(mid, df) < p) lo = mid; else hi = mid; } return (lo + hi) / 2; }
/** vRows/bRows: [{key, day, mult, entryT, asOf}] (replay rows of the variant / m3_exit in one lane) */
function pairedTest(vRows, bRows, sel, o = {}) {
  const c = { ...P2, ...o }, S = sel && typeof sel === 'object' ? sel : { afterDay: sel || null };
  const keep = (r) => (!S.afterDay || r.day > S.afterDay) && (!S.beforeDay || r.day < S.beforeDay)
    && (S.fromMs == null || (r.entryT != null && r.entryT >= S.fromMs)) && (S.hzMs == null || (r.entryT != null && r.asOf != null && r.entryT + S.hzMs <= r.asOf));
  const bm = new Map(); if (!S.ineligible) for (const r of bRows) if (keep(r)) bm.set(r.key, r.mult);
  const pairs = []; if (!S.ineligible) for (const r of vRows) if (keep(r) && bm.has(r.key)) pairs.push({ day: r.day, v: r.mult, d: r.mult - bm.get(r.key) });
  const n = pairs.length, byDay = new Map(); for (const p of pairs) { const a = byDay.get(p.day) || []; a.push(p.d); byDay.set(p.day, a); }
  const blocks = [...byDay.values()], days = blocks.length, mean = (a) => a.reduce((x, y) => x + y, 0) / a.length;
  const out = { n, days, sel: { fromMs: S.fromMs ?? null, beforeDay: S.beforeDay ?? null, hzMs: S.hzMs ?? null, afterDay: S.afterDay ?? null }, mean_v: n ? r4(mean(pairs.map((p) => p.v))) : null, mean_b: n ? r4(mean(pairs.map((p) => p.v - p.d))) : null, diff: n ? r4(mean(pairs.map((p) => p.d))) : null };
  const dayMeans = [...byDay.entries()].sort().map(([d, a]) => [d, r4(mean(a)), a.length]); out.byDay = dayMeans;
  out.daysPos = dayMeans.filter((x) => x[1] > 0).length; out.dayShare = days ? r4(out.daysPos / days) : null;
  const top = [...pairs].sort((a, b) => b.v - a.v).slice(3); out.diff_ex_best3_info = top.length ? r4(mean(top.map((p) => p.d))) : null; // INFO ONLY
  // decision interval: day-clustered t (CR1), df = days - 1, two-sided at the per-test alpha o.alphaTest (default P2.alpha = a family of 1);
  // evolve.js then applies HOLM within the filtered families (holmFamily + finalizeTest below) and the pass / CI are recomputed at the Holm step.
  let se = null, db = null; if (days >= 2) { db = pairs.reduce((a, p) => a + p.d, 0) / n; let ss = 0; for (const b of blocks) { const s = b.reduce((a, d) => a + (d - db), 0); ss += s * s; }
    se = Math.sqrt((days / (days - 1)) * ss) / n; }
  out.df = days >= 2 ? days - 1 : null; out.se = se == null ? null : r4(se); out._d = db; out._se = se;
  out.tstat = se > 0 ? r4(db / se) : (se === 0 && db ? Math.sign(db) * Infinity : null); out.p = se > 0 ? 2 * (1 - tcdf(Math.abs(db / se), days - 1)) : (se === 0 && db ? 0 : null); // two-sided p
  // info only: 95% day-block bootstrap
  let blo = null, bhi = null; if (days >= 2) { const R = rngP(c.seed ^ hashS(o.tag || '')), bs = [];
    for (let k = 0; k < c.draws; k++) { let s = 0, mm = 0; for (let j = 0; j < days; j++) { const b = blocks[Math.floor(R() * days)]; for (const x of b) s += x; mm += b.length; } bs.push(s / mm); }
    bs.sort((a, b) => a - b); const q = (p) => bs[Math.min(bs.length - 1, Math.max(0, Math.floor(p * bs.length)))]; blo = r4(q((1 - c.ci) / 2)); bhi = r4(q(1 - (1 - c.ci) / 2)); }
  out.ci_boot = [blo, bhi]; out.draws = days >= 2 ? c.draws : 0;
  const pre = []; if (S.ineligible) pre.push(`ineligible: ${S.ineligible}`);
  if (n < c.minPairs) pre.push(`paired coins ${n} < ${c.minPairs}`); if (days < c.minDays) pre.push(`finished eligible days ${days} < ${c.minDays}`);
  out.preWin = [...pre]; if (!(out.dayShare >= c.minDayShare)) out.preWin.push(`positive on ${out.daysPos}/${days} days < ${Math.round(c.minDayShare * 100)}%`);
  if (!(out.mean_v > c.minMean)) out.preWin.push(`variant mean ${out.mean_v} not > ${c.minMean.toFixed(2)}`); if (!(out.diff > 0)) out.preWin.push(`mean difference ${out.diff} not > 0`);
  out.preLose = [...pre]; if (!(out.diff < 0)) out.preLose.push(`mean difference ${out.diff} not < 0`);
  out.winFamily = out.preWin.length === 0; out.loseFamily = out.preLose.length === 0; // non-CI conditions met -> member of the promotion / demotion family
  return finalizeTest(out, o.alphaTest ?? c.alpha, 1, 1, 'single test'); }
/** set the decision CI, pass and why at a per-test two-sided alpha (Holm step alpha). */
function finalizeTest(t, alphaStep, step, K, fam) { const tq = t.df ? tinv(1 - alphaStep / 2, t.df) : null;
  t.ci = t._se != null ? [r4(t._d - tq * t._se), r4(t._d + tq * t._se)] : [null, null]; t.tq = tq == null ? null : r4(tq); t.alphaStep = alphaStep;
  t.ciMethod = `day-clustered t, df ${t.df ?? 0}, two-sided alpha ${+alphaStep.toPrecision(3)} (${fam}${K > 1 || step > 1 ? `, Holm step ${step} of ${K}` : ''}; family-wise ${P2.alpha})`;
  const why = [...t.preWin]; if (!(t.ci[0] > 0)) why.push(`CI low ${t.ci[0]} not > 0 (${t.ciMethod})`); t.pass = why.length === 0; t.why = why; return t; }
/** Holm step-down within a family of tests (two-sided p). Rejected tests get the CI at their step alpha; the first non-rejection stops the procedure,
 *  and it and every later test are evaluated at their own step alpha (so they cannot be rejected). kind = 'win' | 'lose' (label only). */
function holmFamily(tests, kind, alpha = P2.alpha) { const T = tests.filter((t) => t.p != null).sort((a, b) => a.p - b.p), K = T.length; let stopA = null;
  T.forEach((t, i) => { const a = alpha / (K - i), rej = stopA == null && t.p <= a; if (!rej && stopA == null) stopA = a;
    // not rejected: CI at the alpha of the step where Holm stopped (p >= that test's p > its alpha, so this CI always contains 0)
    const use = rej ? a : stopA; t.holm = { kind, step: i + 1, K, alphaStep: a, reject: rej, p: +t.p.toPrecision(4) };
    finalizeTest(t, use, i + 1, K, `Holm within the ${kind === 'win' ? 'promotion' : 'demotion'} family${rej ? '' : ', not rejected'}`); if (!rej) t.pass = false; }); return T; }
// 30 Oct 2026: chan_a_both_upgrade (PASS_RULE.md 30 Oct 2026 entry, user-approved) added: never D3/Holm-tested, demoted, promoted, mutated, used as a
// parent or counted in the paper cap by evolve before its pre-registered sample (it lives in experiments.json; this guards a registry copy too).
// 30 Oct 2026 (user-approved 13:53 Dubai): chan_a_m2 (2-minute sell) and chan_a_late_m3 (1-6 h late ChanA call) added on the same terms
// (PASS_RULE.md 30 Oct 2026 entries; pre-registered sample and look dates there).
const EXCLUDED_D3 = /^(chan_a_dd|chan_a_dd_leg|chan_a_hold|chan_a_both_upgrade|chan_a_m2|chan_a_late_m3|a7_.*)$/;
/** D3 for one paper lane. x = { state: 'exploring'|'proven', enteredMs, test (pairedTest result), gateOpen, nowMs }
 *  -> { action: 'keep'|'proven'|'demoted'|'expired-unproven', state, expiresMs, why } */
function d3Lane(x, o = {}) { const c = { ...P2, ...o }, t = x.test || { n: 0, days: 0, ci: [null, null], pass: false };
  const expiresMs = Number.isFinite(x.enteredMs) ? x.enteredMs + c.exploreDays * 86400e3 : null, state = x.state === 'proven' ? 'proven' : 'exploring';
  if (state === 'exploring' && t.pass && x.gateOpen) return { action: 'proven', state: 'proven', expiresMs, why: 'passed the promotion test' };
  const enough = t.n >= c.demoteMinPairs && t.days >= c.demoteMinDays;
  if (x.gateOpen && enough && t.ci && t.ci[1] != null && t.ci[1] < 0) return { action: 'demoted', state: 'demoted', expiresMs, why: `clearly worse than m3_exit: CI ${t.ci[0]}..${t.ci[1]} wholly < 0 (${t.n} coins, ${t.days} days)` };
  if (state === 'exploring' && (expiresMs == null || x.nowMs >= expiresMs)) return { action: 'expired-unproven', state: 'expired-unproven', expiresMs, why: expiresMs == null ? 'no paper entry time: treated as expired' : `${c.exploreDays} days in paper without passing the promotion test` };
  return { action: 'keep', state, expiresMs, why: state === 'exploring' ? (!x.gateOpen ? 'gate closed: no promotion or early stop; clock running' : !enough ? `sample below the early-stop minimum (${t.n}/${c.demoteMinPairs} coins, ${t.days}/${c.demoteMinDays} days)` : 'not passed, not clearly worse') : 'proven' }; }
const describeP2 = (c = P2, base = 'm3_exit', m = null) => `paired vs ${base} on the same coins, only coins entered after the later of the variant's creation time and Phase 1 go-live, on finished Dubai days, whose result is final (entry + the variant's horizon <= as-of; others dropped from both sides): >= ${c.minPairs} coins and >= ${c.minDays} days, day-clustered t-interval (df = days - 1) of the mean difference wholly > 0 at family-wise alpha ${c.alpha} (two-sided), Holm within the filtered family (tests meeting every non-CI condition with the gate open${m ? `; this run: ${m}` : ''}), mean difference > 0 on >= ${Math.round(c.minDayShare * 100)}% of days, variant mean > ${c.minMean.toFixed(2)}; else 'exploring'. Without-best-3 and the day-block bootstrap = info only. D3: a variant that entered paper in a lane without passing is 'exploring' there for up to ${c.exploreDays} days from its paper entry; it is 'proven' once it passes (gate open); early stop -> 'demoted' only if the CI is wholly < 0 with >= ${c.demoteMinPairs} coins over >= ${c.demoteMinDays} finished days (gate open); at ${c.exploreDays} days still unproven -> 'expired-unproven' (clock runs while the gate is closed); stops new entries only, nothing deleted, open positions run to exit; D5/A7 excluded. Both need the lane AND type B9 gate open (gate refreshed by run.sh; older than ${GATE_MAX_AGE_H} h or missing = closed)`;
// ---- B6 (Phase 2): no near-copy variants. A generated variant is rejected before it enters the registry when, against ANY existing variant
// (controls, paper, exploring, demoted, or one born earlier in the same run), its per-coin replay results over all lanes (same alert keys) have
// mean |difference| <= B6.maxMad (0.015x per coin) AND Pearson correlation >= B6.minRho (0.95), on >= B6.minN common coins. Calibrated on the
// 37 registry variants (21 Oct): it catches the hardCapH 3 vs 4 h runner twins (0.001), stop-vs-no-stop runner twins (0.004-0.005) and
// evo_1020_x3 ~ evo_moonbag40 (0.008), but keeps evo_moonbag40 vs evo_moonbag50 (0.022) and steady/moonshot families apart.
const B6 = { maxMad: 0.015, minRho: 0.95, minN: 100 };
function similarity(a, b) { const x = [], y = []; for (const [k, v] of a) if (b.has(k)) { x.push(v); y.push(b.get(k)); } const n = x.length; if (!n) return { n: 0 };
  const mx = x.reduce((s, v) => s + v, 0) / n, my = y.reduce((s, v) => s + v, 0) / n; let sxy = 0, sxx = 0, syy = 0, ad = 0;
  for (let i = 0; i < n; i++) { sxy += (x[i] - mx) * (y[i] - my); sxx += (x[i] - mx) ** 2; syy += (y[i] - my) ** 2; ad += Math.abs(x[i] - y[i]); }
  return { n, rho: sxx && syy ? r4(sxy / Math.sqrt(sxx * syy)) : (ad === 0 ? 1 : 0), mad: r4(ad / n) }; }
const nearCopy = (s, c = B6) => !!(s && s.n >= c.minN && s.mad <= c.maxMad && s.rho >= c.minRho);
// Oct 21 measurement fixes (PASS_RULE.md): a variant demoted or expired-unproven in a lane never auto-promotes back into that lane;
// evolve.js lists it as a 're-entry proposal (user approval needed)' instead.
const REENTRY_LABEL = 're-entry proposal (user approval needed)';
function reentryBlocked(v, lane) { const st = v?.laneState?.[lane]?.state;
  return st === 'demoted' || st === 'expired-unproven' || (v?.demotions || []).some((d) => d.lane === lane && (d.verdict === 'demoted' || d.verdict === 'expired-unproven')); }
module.exports = { reentryBlocked, REENTRY_LABEL, finalizeTest, holmFamily, C, AUTO_PROMOTE, promoteOk, describe, B9_MAX_GAP_PTS, GATE_MAX_AGE_H, GATE_MIN_COINS, gateFresh, tcdf, tinv, laneOpen, strategyType, P2, pairedTest, d3Lane, EXCLUDED_D3, describeP2, B6, similarity, nearCopy };
