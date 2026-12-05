#!/usr/bin/env node
'use strict';
// PAPER-ONLY daily strategy evolution. One run = one review:
//   1. generate ~8 new exit-strategy variants (hypothesis bank first, then mutations of the most promising variants)
//   2. replay every control + candidate + paper variant over all past alerts with candles, per lane (paper/evolve/replay.js fill model),
//      split train / holdout by Asia/Dubai day (alternate days: 1st, 3rd, ... day = train, 2nd, 4th, ... = holdout)
//   3. Phase 2 (21 Oct 2026, user-approved; paper/evolve/rule.js pairedTest): promote (per lane) a variant into paper only if it passes the
//      paired coin-by-coin test vs m3_exit on days after its creation (day-block bootstrap CI > 0, positive on >= 60% of days, mean > 1.00),
//      the lane AND its strategy type are open in the B9 gate, and fewer than registry.maxPaperVariants (8) non-control variants are in paper.
//      D3: every paper variant is re-tested in each of its lanes; once the sample is big enough a fail takes it out of that lane (no new entries;
//      open positions run to their exit; nothing is deleted). Variants that do not pass are 'exploring'. B6: near-copies of an existing variant
//      (per-coin replay results) are not generated. C8: every variant carries a descriptive `label` next to its code.
//      The old 2026-10-19 holdout rule (promoteOk) is still computed and reported for comparison only.
//   4. FLAG (never retire, never delete) a paper variant that was worst-in-lane in live paper for 3 consecutive reviews, or is below 0.8x
//      mean over 50+ live paper trades. Flagged variants keep trading in paper; only the user deletes. Controls are never flagged.
//   chan_a_both (2026-10-18): evaluation sub-lane of chan_a = signals tagged 'both' as of entry + registry.chan_aBothGraceMs (data.js), judged
//      separately with the same rules; a variant promoted into chan_a_both paper-trades only those signals (trader lane 'chan_a_both').
//   chan_b (2026-10-19): a private signal group lane (data.js chan_b loader), judged and promoted per lane with the same rules; live paper
//      numbers of a variant = only its own 'chan_b' positions since promotion (no aliasing from other lanes).
//   5. write paper/evolve/registry.json (atomic; the paper trader hot-reloads it), data/evolve_<date>.md, data/evolve_latest.txt.
// READ-ONLY on launches.db, chan_a.db, chan_b.db, paper.db. No network, no keys, no messages, no trades.
// Usage: node paper/evolve/evolve.js [--dry] [--date YYYY-MM-DD] [--n 8]
require('../../lib/node22');
const fs = require('fs'), path = require('path'), { DatabaseSync } = require('node:sqlite');
const RP = require('./replay'), DL = require('./data'), S = require('./sim'), RULE = require('./rule'), DAYS = require('./days'), NM = require('./names');
const arg = (k, d) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : d; };
const DRY = process.argv.includes('--dry'), D = RP.D, cfg = RP.cfg;
// Dobby fix 4 (21 Oct 2026): --date only for dry runs (a real run must use today's Dubai date: creation times, clocks and finished days depend on it)
if (process.argv.includes('--date') && !DRY) { console.error('evolve: --date is only allowed with --dry (real runs use today)'); process.exit(2); }
const REG = process.env.EVOLVE_REGISTRY || path.join(__dirname, 'registry.json');
const DATE = arg('--date', DL.dubaiDay(Date.now())), NNEW = +arg('--n', 8), BASE = 'm3_exit', LANES = ['lane1_2nd_va', 'first_alert', 'chan_a', 'chan_a_both', 'chan_b'];
const CHAN_B_TAGS = ['first_in', 'accumulation', 'midcap', 'scalp', 'other', 'manual'];
const C = { ...RULE.C, worstStreak: 3, lowMean: 0.8, lowMeanN: 50, worstMinN: 5 };
const reg = JSON.parse(fs.readFileSync(REG, 'utf8')), V = reg.variants;
// RETIRED (30 Oct 2026, user decision 00:20 Dubai): variants the user deleted from paper (registry status 'retired' + reg.retired list). They stay in
// the registry (params, history, flags: open positions finish under their own rules; the record is kept) but are never tested, promoted,
// re-proposed or used as mutation parents; their codes and exact params are blocked from regeneration (B6 still rejects near-copies of them).
const RETIRED = new Set([...(reg.retired || []).map((r) => r.code), ...Object.entries(V).filter(([, v]) => v.status === 'retired').map(([k]) => k)]), isRetired = (k) => RETIRED.has(k);
// Phase 2: 'candidate' is now called 'exploring' (did not pass the promotion rule); C8: every variant carries a descriptive label (code unchanged)
for (const [k, v] of Object.entries(V)) { if (v.status === 'candidate') v.status = 'exploring'; if (!v.label) v.label = NM.labelOf(k, v.params); }
// Dobby fix 4: creation time in ms (new variants: the run time). Older variants only have the Dubai creation date (origin): createdMs = the END
// of that Dubai day (conservative, createdMsSource 'origin-day-end'). No creation date -> ineligible for promotion and the D3 test.
for (const v of Object.values(V)) if (v.status !== 'control' && !Number.isFinite(v.createdMs) && /^\d{4}-\d{2}-\d{2}$/.test(v.origin || '')) { v.createdMs = Date.parse(`${v.origin}T00:00:00+04:00`) + 86400e3; v.createdMsSource = 'origin-day-end'; }
// jev_m3 (PASS_RULE 22 Oct 2026) counts toward the paper-variant cap of 8 while it is switched on (experiments.json jev.enabled AND strategies.jev_m3.enabled)
// EXP_NAMES (23 Oct 2026, cosmetic): the Jev variant(s) actually counted, for the report label only; the counting itself is unchanged.
let EXP_CAP = 0; const EXP_NAMES = []; try { const x = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'experiments.json'), 'utf8')); EXP_CAP = x.jev?.enabled === true && x.strategies?.jev_m3?.enabled !== false && x.jev?.countsTowardCap !== false ? 1 : 0;
  if (EXP_CAP) EXP_NAMES.push('jev_m3');
  // jev_p3 (PASS_RULE 22 Oct 2026) counts the same way while switched on (jevp3.enabled AND strategies.jev_p3.enabled); its go-live turns jev_m3 off
  EXP_CAP += x.jevp3?.enabled === true && x.strategies?.jev_p3?.enabled !== false && x.jevp3?.countsTowardCap !== false ? 1 : 0; if (EXP_CAP > EXP_NAMES.length) EXP_NAMES.push('jev_p3'); } catch {}
let GOLIVE_MS = null; try { GOLIVE_MS = JSON.parse(fs.readFileSync(path.join(__dirname, '..', 'experiments.json'), 'utf8')).goLiveMs ?? null; } catch {}
const NOW = Date.now();
const clone = (x) => JSON.parse(JSON.stringify(x)), r3 = (x) => (x == null ? null : +x.toFixed(3));
const TRAIL_STD = [[2, 0.25], [4, 0.35], [10, 0.5], [null, 0.6]];
// ---- hypothesis bank (each used once; id = registry name suffix) ----
const BANK = [
  // (2026-10-18b) moonshot fix family. paper.db: most moonshot trades exit on the 15-min time stop at 0.25-0.56x (already crashed), and on coins
  // with a 6h ATH >= 3x moonshot averages only 1.3-1.6x (a 35x coin -> 1.79x: 50% at 2x, trail out after a 4.08x peak;
  // another coin hit the 2h hard cap at 1.48x, then ran to 5-6.6x). Fix = early_out's fast loser cut + a 2x take + a moon bag on a wide trail,
  // no 2h hard cap, 24 h safety cap (replay bars: data.HORIZON_MS, see data.js for the candle-retention / quiet-coin limits).
  { id: 'moonbag50', why: 'moonshot fix: early cut (3-5 min < 1.1x) + 50% at 2x, moon bag on a 50%-off-peak trail, 24 h cap (no 2h cap)', p: { earlyStop: { from: 3, to: 5, below: 1.1 }, timeStop: { min: 15, below: 1.1 }, tps: [[2, 0.5]], trail: { after: 'tp', steps: [[null, 0.5]] }, hardCapH: 24 } },
  { id: 'moonbag33', why: 'moonshot fix: early cut (3-5 min < 1.1x) + only 33% at 2x, 67% moon bag on a 50%-off-peak trail, 24 h cap', p: { earlyStop: { from: 3, to: 5, below: 1.1 }, timeStop: { min: 15, below: 1.1 }, tps: [[2, 0.33]], trail: { after: 'tp', steps: [[null, 0.5]] }, hardCapH: 24 } },
  { id: 'moonbag_arm3', why: 'moonshot fix: early cut + 50% at 2x; bag trail 60% off peak below a 3x peak (~breakeven floor), 50% above, 24 h cap', p: { earlyStop: { from: 3, to: 5, below: 1.1 }, timeStop: { min: 15, below: 1.1 }, tps: [[2, 0.5]], trail: { after: 'tp', steps: [[3, 0.6], [null, 0.5]] }, hardCapH: 24 } },
  { id: 'moonbag33_arm3', why: 'moonshot fix: early cut + 33% at 2x + 25% at 10x; bag trail 60% below 3x, 50% 3-10x, 60% above, 24 h cap', p: { earlyStop: { from: 3, to: 5, below: 1.1 }, timeStop: { min: 15, below: 1.1 }, tps: [[2, 0.33], [10, 0.25]], trail: { after: 'tp', steps: [[3, 0.6], [10, 0.5], [null, 0.6]] }, hardCapH: 24 } },
  { id: 'moonbag40', why: 'moonshot fix: early cut + 50% at 2x, moon bag on a 40% trail (50% above 5x), 24 h cap', p: { earlyStop: { from: 3, to: 5, below: 1.1 }, timeStop: { min: 15, below: 1.1 }, tps: [[2, 0.5]], trail: { after: 'tp', steps: [[5, 0.4], [null, 0.5]] }, hardCapH: 24 } },
  { id: 'moonbag_fast', why: 'moonshot fix, faster cut: early stop 2-6 min < 1.05x, 10-min time stop < 1.2x, 33% at 2x, bag 60%/50% trail (3x), 24 h cap', p: { earlyStop: { from: 2, to: 6, below: 1.05 }, timeStop: { min: 10, below: 1.2 }, tps: [[2, 0.33]], trail: { after: 'tp', steps: [[3, 0.6], [null, 0.5]] }, hardCapH: 24 } },
  { id: 'm3run', why: 'm3_exit is least bad: exit at 3 min unless already running (>=1.3x), runners then ride a loose trail; -30% stop', p: { timeStop: { min: 3, below: 1.3 }, stopX: 0.7, trail: { after: 'arm', armAtX: 1.3, steps: [[2, 0.3], [4, 0.4], [10, 0.5], [null, 0.6]] }, hardCapH: 2 } },
  { id: 'm3run_tp', why: 'm3 runner + small first take (25% at 3x) and loose late trail (Caramel 7.9x exited ~2x)', p: { timeStop: { min: 3, below: 1.25 }, stopX: 0.7, tps: [[3, 0.25]], trail: { after: 'tp', steps: [[4, 0.4], [10, 0.5], [null, 0.6]] }, hardCapH: 2 } },
  { id: 'moon_ts5', why: 'moonshot dies on its 15-min time stop (avg 0.27x): move the time stop to 5 min below 1.0x', p: { ...clone(cfg.strategies.moonshot), timeStop: { min: 5, below: 1.0 } } },
  { id: 'smalltake', why: 'smaller first takes (25% at 2x, 25% at 5x, 25% at 20x), looser trail after the first TP', p: { tps: [[2, 0.25], [5, 0.25], [20, 0.25]], trail: { after: 'tp', steps: [[3, 0.4], [8, 0.5], [null, 0.6]] }, timeStop: { min: 3, below: 1.1 }, hardCapH: 3 } },
  { id: 'latetrail', why: 'later trail: 1/3 at 2x, trail only armed at 3x and wide (45-60%)', p: { tps: [[2, 0.33]], trail: { after: 'arm', armAtX: 3, steps: [[5, 0.45], [null, 0.6]] }, timeStop: { min: 3, below: 1.15 }, stopX: 0.7, hardCapH: 3 } },
  { id: 'm2', why: 'm3 neighbour: exit everything at 2 min', p: { exitAtMin: 2 } },
  { id: 'm5', why: 'm3 neighbour: exit everything at 5 min', p: { exitAtMin: 5 } },
  { id: 'nostop_ts', why: 'stops gap through (-30% exits ~0.63x): no price stop, only a 3-min time stop and a wide trail after 1.5x', p: { timeStop: { min: 3, below: 1.2 }, trail: { after: 'arm', armAtX: 1.5, steps: [[3, 0.35], [10, 0.5], [null, 0.6]] }, hardCapH: 2 } },
  { id: 'm1run', why: 'exit at 1 min unless >= 1.2x, then trail', p: { timeStop: { min: 1, below: 1.2 }, trail: { after: 'arm', armAtX: 1.2, steps: [[2, 0.3], [5, 0.4], [null, 0.55]] }, hardCapH: 2 } },
  { id: 'wide_stop', why: 'wider -50% stop (fewer gap-through stops) with the m3 runner rule', p: { timeStop: { min: 3, below: 1.3 }, stopX: 0.5, trail: { after: 'arm', armAtX: 1.3, steps: [[2, 0.3], [4, 0.4], [null, 0.6]] }, hardCapH: 2 } },
];
// ---- mutation ----
function mutate(p0, R) {
  const p = clone(p0), pick = (a) => a[Math.floor(R() * a.length)], j = (x, lo, hi, d = 2) => +Math.min(hi, Math.max(lo, x)).toFixed(d), f = () => 0.8 + 0.45 * R();
  const ops = [];
  if (p.exitAtMin != null) ops.push(() => { p.exitAtMin = j(p.exitAtMin + pick([-1, 1, 2]), 1, 15, 0); });
  if (p.timeStop) ops.push(() => { p.timeStop.min = j(p.timeStop.min + pick([-2, -1, 1, 2]), 1, 30, 0); }, () => { p.timeStop.below = j(p.timeStop.below + pick([-0.1, -0.05, 0.05, 0.1]), 0.8, 2); });
  if (p.stopX) ops.push(() => { p.stopX = j(p.stopX + pick([-0.1, -0.05, 0.05]), 0.4, 0.85); }, () => { delete p.stopX; });
  else ops.push(() => { p.stopX = pick([0.5, 0.6, 0.7]); });
  if (p.tps?.length) ops.push(() => { const t = pick(p.tps); t[0] = j(t[0] * f(), 1.3, 50); }, () => { const t = pick(p.tps); t[1] = j(t[1] * f(), 0.1, 1); }, () => { p.tps.sort((a, b) => a[0] - b[0]); });
  else ops.push(() => { p.tps = [[pick([2, 3, 4]), pick([0.2, 0.25, 0.33])]]; });
  if (p.trail) ops.push(() => { const s = pick(p.trail.steps); s[1] = j(s[1] + pick([-0.05, 0.05, 0.1]), 0.1, 0.8); },
    () => { if (p.trail.after === 'arm') p.trail.armAtX = j((p.trail.armAtX || 1.5) * f(), 1.1, 10); else { p.trail.after = 'arm'; p.trail.armAtX = pick([1.3, 1.5, 2, 3]); } });
  else ops.push(() => { p.trail = { after: 'tp', steps: clone(TRAIL_STD) }; });
  if (p.hardCapH) ops.push(() => { p.hardCapH = p.hardCapH > 6 ? pick([12, 24, 48]) : pick([1, 2, 3, 4]); }); // long-hold (moon bag) family keeps a long cap
  if (p.exitAtMin == null && !p.timeStop) ops.push(() => { p.timeStop = { min: pick([2, 3, 5]), below: pick([1.1, 1.2, 1.3]) }; });
  const k = 1 + Math.floor(R() * 2); for (let i = 0; i < k; i++) pick(ops)();
  if (p.tps) { p.tps.sort((a, b) => a[0] - b[0]); let s = 0; p.tps = p.tps.filter((t) => (s += t[1]) <= 1.0001); if (!p.tps.length) delete p.tps; }
  if (p.trail && p.trail.after === 'tp' && !p.tps) p.trail.after = 'arm', p.trail.armAtX = p.trail.armAtX || 1.5;
  if (p.exitAtMin != null) for (const k2 of Object.keys(p)) if (k2 !== 'exitAtMin') delete p[k2];
  return p;
}
// (2026-10-18b) canonical deep signature. The old JSON.stringify(p, Object.keys(p).sort()) used the top-level keys as a whitelist at every
// depth, so nested values (trail steps, timeStop/earlyStop fields) were dropped and distinct variants collided as duplicates.
const canon = (x) => Array.isArray(x) ? x.map(canon) : x && typeof x === 'object' ? Object.fromEntries(Object.keys(x).sort().map((k) => [k, canon(x[k])])) : x;
const sig = (p) => JSON.stringify(canon(p));
// ---- replay all ----
const t0 = Date.now(), data = DL.load(D, cfg, { chan_aBothGraceMs: reg.chan_aBothGraceMs ?? DL.CHAN_A_BOTH_GRACE_MS });
// Phase 1 D1: fixed persisted day labels (paper/evolve/days.json via days.js) instead of list position (labels flipped as old candles go)
const DAYS_FILE = process.env.EVOLVE_DAYS || path.join(__dirname, 'days.json'), DSTORE = DAYS.load(DAYS_FILE, reg);
const days = {}; for (const [lane, T] of Object.entries(data.lanes)) days[lane] = DAYS.label(DSTORE, lane, T.map((t) => t.day));
function evalVariant(params) { const out = {};
  for (const lane of LANES) { const T = data.lanes[lane] || []; const R = RP.score(params, T), hs = new Set(days[lane]?.hold || []);
    out[lane] = { all: RP.summ(R), train: RP.summ(R.filter((r) => !hs.has(r.day))), hold: RP.summ(R.filter((r) => hs.has(r.day))),
      byTag: lane === 'chan_a' ? Object.fromEntries(['early', 'whale', 'both'].map((g) => [g, RP.summ(R.filter((r) => r.tag === g))]))
        : lane === 'chan_b' ? Object.fromEntries(CHAN_B_TAGS.map((g) => [g, RP.summ(R.filter((r) => r.tag === g))])) : undefined };
    Object.defineProperty(out[lane], 'rows', { value: R, enumerable: false }); } // per-coin rows for the paired test / B6 (not saved)
  return out; }
// B6 per-coin vector over all lanes (chan_a_both is a subset of chan_a: left out so it is not counted twice)
const vecOf = (sc) => { const m = new Map(); for (const lane of LANES) if (lane !== 'chan_a_both') for (const r of sc[lane].rows) m.set(lane + '|' + r.key, r.mult); return m; };
const SCORES = {}, VEC = {}; for (const [k, v] of Object.entries(V)) { SCORES[k] = evalVariant(v.params); if (!RULE.EXCLUDED_D3.test(k)) VEC[k] = vecOf(SCORES[k]); } // 30 Oct 2026: EXCLUDED_D3 (chan_a_both_upgrade) not a B6 reference
const b6Rejected = []; let b6Evals = 0;
function b6Check(params, why) { b6Evals++; const sc = evalVariant(params), vec = vecOf(sc); let best = null;
  for (const [o, ov] of Object.entries(VEC)) { const sm = RULE.similarity(vec, ov); if (RULE.nearCopy(sm) && (!best || sm.mad < best.mad)) best = { of: o, ...sm }; }
  if (best) { b6Rejected.push({ proposal: why, label: NM.describe(params), nearCopyOf: best.of, mad: best.mad, rho: best.rho, n: best.n }); return null; } return { sc, vec }; }
// generate
const R = S.rng(S.hash(DATE)), have = new Set([...Object.values(V).map((v) => sig(v.params)), ...(reg.retired || []).filter((r) => r.params).map((r) => sig(r.params))]), born = [];
const stamp = DATE.slice(5).replace('-', '');
for (const h of BANK) { if (born.length >= Math.min(6, NNEW)) break; const name = `evo_${h.id}`; if (V[name] || RETIRED.has(name) || have.has(sig(h.p))) continue;
  const ok = b6Check(h.p, `bank ${name}`); if (!ok) continue; // B6: near-copy of an existing variant -> not generated
  V[name] = { params: h.p, status: 'exploring', label: NM.labelOf(name, h.p), origin: DATE, createdMs: NOW, parent: null, hypothesis: h.why, lanes: [], history: [], flags: [], worstStreak: {} }; have.add(sig(h.p)); born.push(name); SCORES[name] = ok.sc; VEC[name] = ok.vec; }
// promising parents = best train mean per lane among non-control variants (from the last review), plus m3_exit
const prev = Object.entries(V).filter(([k, v]) => v.status !== 'control' && !isRetired(k) && v.history.length && !RULE.EXCLUDED_D3.test(k)).map(([k, v]) => [k, Math.max(...LANES.map((l) => v.history[v.history.length - 1]?.lanes?.[l]?.train?.mean ?? 0))]).sort((a, b) => b[1] - a[1]).slice(0, 3).map((x) => x[0]);
const parents = [...prev, BASE, 'evo_m3run'].filter((k) => V[k] && !RULE.EXCLUDED_D3.test(k)); // 30 Oct 2026: never a mutation parent
for (let tries = 0, m = 0; born.length < NNEW && tries < 200 && b6Evals < 80; tries++) { const par = parents[tries % parents.length], p = mutate(V[par].params, R); if (have.has(sig(p))) continue;
  have.add(sig(p)); const ok = b6Check(p, `mutation of ${par}`); if (!ok) continue; // B6
  const name = `evo_${stamp}_x${++m}`; V[name] = { params: p, status: 'exploring', label: NM.labelOf(name, p), origin: DATE, createdMs: NOW, parent: par, hypothesis: `mutation of ${par}`, lanes: [], history: [], flags: [], worstStreak: {} }; born.push(name); SCORES[name] = ok.sc; VEC[name] = ok.vec; }
// B6 retro check (info): registry variants, in creation order, that the B6 rule would have rejected as a near-copy of an earlier one
const b6Retro = []; { const order = Object.keys(V).filter((k) => !born.includes(k) && VEC[k]), seen = [];
  for (const k of order) { let best = null; for (const o of seen) { const sm = RULE.similarity(VEC[k], VEC[o]); if (RULE.nearCopy(sm) && (!best || sm.mad < best.mad)) best = { of: o, ...sm }; }
    if (best && V[k].status !== 'control') b6Retro.push({ k, status: V[k].status, nearCopyOf: best.of, mad: best.mad, rho: best.rho }); else seen.push(k); } }
// live paper per lane/strategy
let live = []; try { const pdb = new DatabaseSync(path.join(D, 'paper.db'), { readOnly: true }); live = pdb.prepare("SELECT COALESCE(lane,'lane1_2nd_va') lane, strategy, token, opened_ms, mult, COALESCE(sig_tag_buy, sig_tag) tag FROM positions WHERE mode='live' AND status='closed' AND mult IS NOT NULL AND parent_id IS NULL").all(); pdb.close(); } catch {} // Phase 1 D2: tag known at the buy (sig_tag_final had look-ahead)
// chan_a_both live = the variant's own chan_a_both positions + chan_a-lane positions whose final tag is 'both' AND that were 'both' within the grace
// at entry (data.chan_aBoth.mints); one row per (strategy, mint), the chan_a_both row wins (controls only trade in chan_a -> their chan_a_both = filtered chan_a).
live = RP.addChanABothLive(live, data); // same function replay.js --check --gate uses (Dobby fix 3)
const liveOf = (lane, s, sinceMs = 0) => { const M = live.filter((r) => r.lane === lane && r.strategy === s && r.opened_ms >= sinceMs).map((r) => r.mult); return { n: M.length, mean: M.length ? r3(M.reduce((a, b) => a + b, 0) / M.length) : null }; };
// promote (per lane)
const promoted = [], flagged = [], reentry = [], b9Blocked = [], demoted = [], demoteHeld = [], capped = [], nPaper = () => Object.values(V).filter((v) => v.status === 'paper').length + EXP_CAP;
// B9 gate (follow-up 21 Oct 2026): lanes where replay does not yet match live within RULE.B9_MAX_GAP_PTS get no promotion (or Phase 2 demotion)
let GATE = null, GATE_NOTE = 'missing: every lane closed'; try { GATE = JSON.parse(fs.readFileSync(RP.GATE_PATH, 'utf8')); GATE_NOTE = GATE.updated; } catch {}
if (GATE && !RULE.gateFresh(GATE, NOW)) { GATE_NOTE = `STALE (updated ${GATE.updated}, older than ${RULE.GATE_MAX_AGE_H} h): every lane closed`; GATE = null; } // Dobby fix 2
const base = SCORES[BASE], cands = [], P2T = {}, oldRule = [];
// Dobby fixes 1/4/5: eligible coins = entered at/after max(createdMs, go-live), finished Dubai days only (< DATE), result final (entry + the
// variant's horizon <= as-of; both sides); Bonferroni m = every non-control variant x lane tested this run.
const M_TESTS = Object.entries(V).filter(([k, v]) => v.status !== 'control' && !RULE.EXCLUDED_D3.test(k)).length * LANES.length;
// --whatif-from-creation (DRY ONLY, analysis): ignore the go-live floor to see how the rule would act on pre-go-live data; never used by real runs
const WHATIF = DRY && process.argv.includes('--whatif-from-creation');
const selOf = (v) => (!Number.isFinite(v.createdMs) ? { ineligible: 'no creation date' } : { fromMs: WHATIF ? v.createdMs : Math.max(v.createdMs, GOLIVE_MS || 0), beforeDay: DATE, hzMs: RP.horizonOf(v.params) });
const tOf = (k, lane) => ((P2T[k] ||= {})[lane] ||= RULE.pairedTest(SCORES[k][lane].rows, base[lane].rows, selOf(V[k]), { tag: `${k}|${lane}`, m: M_TESTS }));
const brief = (t) => ({ holm: t.holm || null, n: t.n, days: t.days, mean_v: t.mean_v, mean_b: t.mean_b, diff: t.diff, ci: t.ci, ciMethod: t.ciMethod, ci_boot_info: t.ci_boot, dayShare: t.dayShare, diff_ex_best3_info: t.diff_ex_best3_info, pass: t.pass, why: t.why });
// Multiple testing (tuned 21 Oct 2026, Dobby): HOLM within filtered families, family-wise alpha 0.05 (RULE.holmFamily). Promotion family =
// tests meeting every non-CI condition (t.winFamily) in lanes whose lane AND type gate is open: non-paper lanes and exploring paper lanes (could
// become proven). Demotion family = paper lanes (exploring or proven) with the gate open, the minimum sample and mean diff < 0 (t.loseFamily).
// Gate-closed tests can't act and stay outside the families (reported at single-test alpha only).
const famWin = [], famLose = [];
for (const [k, v] of Object.entries(V)) { if (v.status === 'control' || isRetired(k) || RULE.EXCLUDED_D3.test(k)) continue;
  for (const lane of LANES) { if (!base[lane]?.all?.n || !RULE.laneOpen(GATE, lane, v.params)) continue; const t = tOf(k, lane), inPaper = v.status === 'paper' && v.lanes.includes(lane);
    if (t.winFamily && (!inPaper || (v.laneState?.[lane]?.state || 'exploring') !== 'proven')) famWin.push(Object.assign(t, { _k: k, _lane: lane }));
    if (inPaper && t.loseFamily) famLose.push(Object.assign(t, { _k: k, _lane: lane })); } }
RULE.holmFamily(famWin, 'win'); RULE.holmFamily(famLose, 'lose');
const FAM = { win: famWin.map((t) => ({ k: t._k, lane: t._lane, ...t.holm, diff: t.diff, ci: t.ci })), lose: famLose.map((t) => ({ k: t._k, lane: t._lane, ...t.holm, diff: t.diff, ci: t.ci })) };
// D3 (user-approved 21 Oct 2026, RULE.d3Lane) first: every paper variant, each of its lanes. Existing paper lanes start 'exploring' (none was
// promoted by the paired rule); the 21-day clock starts at v.promoted[lane] (the time it entered paper in that lane).
const d3 = [], dubai = (ms) => (Number.isFinite(ms) ? new Date(ms + 4 * 3600e3).toISOString().slice(0, 16).replace('T', ' ') : '-');
for (const [k, v] of Object.entries(V)) { if (v.status !== 'paper' || RULE.EXCLUDED_D3.test(k)) continue; v.laneState ||= {};
  for (const lane of [...v.lanes]) { const st = (v.laneState[lane] ||= { state: 'exploring', enteredMs: v.promoted?.[lane] ?? null });
    if (!Number.isFinite(st.enteredMs) && Number.isFinite(v.promoted?.[lane])) st.enteredMs = v.promoted[lane];
    const t = tOf(k, lane), gateOpen = RULE.laneOpen(GATE, lane, v.params), r = RULE.d3Lane({ state: st.state, enteredMs: st.enteredMs, test: t, gateOpen, nowMs: NOW });
    st.expiresMs = st.state === 'proven' || r.state === 'proven' ? null : r.expiresMs; st.lastCheck = { date: DATE, action: r.action, why: r.why, gateOpen, test: brief(t) };
    d3.push({ k, lane, state: st.state, action: r.action, why: r.why, gateOpen, enteredMs: st.enteredMs, expiresMs: r.expiresMs, t: brief(t) });
    if (r.action === 'proven') { st.state = 'proven'; st.provenDate = DATE; (v.promotions ||= []).push({ date: DATE, lane, rule: 'phase2-paired (proven while exploring)', test: brief(t) }); }
    else if (r.action === 'demoted' || r.action === 'expired-unproven') { st.state = r.action; st.stoppedDate = DATE; v.lanes = v.lanes.filter((l) => l !== lane);
      (v.demotions ||= []).push({ date: DATE, lane, verdict: r.action, why: r.why, test: brief(t), note: 'stops new paper entries in this lane only; open positions run to their exit; nothing deleted' });
      demoted.push({ k, lane, verdict: r.action, why: r.why, t: brief(t) });
      if (!v.lanes.length) v.status = Object.values(v.laneState).some((x) => x.state === 'demoted') ? 'demoted' : 'expired-unproven'; }
    else demoteHeld.push({ k, lane, why: r.why, t: brief(t) }); } }
for (const [k, v] of Object.entries(V)) { if (v.status === 'control' || isRetired(k)) continue;
  for (const lane of LANES) { if (v.lanes.includes(lane) || demoted.some((d) => d.k === k && d.lane === lane) || RULE.EXCLUDED_D3.test(k)) continue; const s = SCORES[k][lane], b = base[lane];
    if (s?.hold?.n && b?.hold?.n && RULE.promoteOk(s, b, days[lane]?.hold.length || 0, C)) oldRule.push({ k, lane }); // old 2026-10-19 rule: info only
    if (!b?.all?.n) continue; const t = tOf(k, lane); if (!t.pass) continue;
    if (RULE.reentryBlocked(v, lane)) { reentry.push({ k, lane, was: v.laneState?.[lane]?.state || 'demoted', margin: t.diff, ciLo: t.ci[0], t: brief(t) }); continue; } // never auto re-promote (Oct 21 measurement fixes)
    if (!RULE.laneOpen(GATE, lane, v.params)) { b9Blocked.push({ k, lane, type: RULE.strategyType(v.params), margin: t.diff, ciLo: t.ci[0] }); continue; } // B9 gate per lane + type
    cands.push({ k, lane, margin: t.diff, ciLo: t.ci[0], t: brief(t) }); } }
cands.sort((a, b) => b.ciLo - a.ciLo || b.margin - a.margin);
const wouldPromote = []; // only when RULE.AUTO_PROMOTE is false (report only)
for (const c of cands) { const v = V[c.k]; if (!RULE.AUTO_PROMOTE) { wouldPromote.push(c); continue; }
  if (v.status !== 'paper' && nPaper() >= (reg.maxPaperVariants || 8)) { capped.push(c); continue; }
  v.status = 'paper'; v.lanes.push(c.lane); v.promoted = v.promoted || {}; v.promoted[c.lane] = NOW; (v.laneState ||= {})[c.lane] = { state: 'proven', enteredMs: NOW, provenDate: DATE, expiresMs: null }; (v.promotions ||= []).push({ date: DATE, lane: c.lane, rule: 'phase2-paired', test: c.t }); promoted.push(c); }
for (const v of Object.values(V)) if (v.status === 'paper' && !v.lanes.length) v.status = Object.values(v.laneState || {}).some((x) => x.state === 'demoted') ? 'demoted' : 'expired-unproven';
// flag (live paper reviews; once per Dubai date per lane)
for (const lane of LANES) {
  const inLane = Object.entries(V).filter(([, v]) => v.status === 'control' || (v.status === 'paper' && v.lanes.includes(lane)));
  for (const [k, v] of inLane) { if (v.status === 'control') continue; const since = v.promoted?.[lane] || 0, me = liveOf(lane, k, since);
    v.worstStreak = v.worstStreak || {}; const ws = v.worstStreak[lane] || { n: 0, last: null };
    if (ws.last !== DATE && me.n >= C.worstMinN) { const others = inLane.map(([o]) => [o, liveOf(lane, o, since)]).filter(([, x]) => x.n >= C.worstMinN);
      const worst = others.sort((a, b) => a[1].mean - b[1].mean)[0]?.[0]; ws.n = worst === k ? ws.n + 1 : 0; ws.last = DATE; }
    v.worstStreak[lane] = ws;
    const why = ws.n >= C.worstStreak ? `worst-in-lane ${lane} for ${ws.n} consecutive reviews` : me.n >= C.lowMeanN && me.mean < C.lowMean ? `below ${C.lowMean}x mean (${me.mean}) over ${me.n} live paper trades in ${lane}` : null;
    if (why) { const f = v.flags.find((x) => x.lane === lane && x.kind === (ws.n >= C.worstStreak ? 'worst' : 'low'));
      if (!f) v.flags.push({ date: DATE, lane, kind: ws.n >= C.worstStreak ? 'worst' : 'low', reason: why, action: 'flagged for deletion (recommendation only; still running in paper; user decides)' }); else f.reason = why, f.updated = DATE;
      flagged.push({ k, lane, why }); } } }
// history
for (const [k, v] of Object.entries(V)) { const h = { date: DATE, lanes: {} };
  for (const lane of LANES) { const s = SCORES[k][lane]; h.lanes[lane] = { all: pick(s.all), train: pick(s.train), hold: pick(s.hold), live: liveOf(lane, k) }; if (s.byTag) h.lanes[lane].byTag = Object.fromEntries(Object.entries(s.byTag).map(([g, x]) => [g, pick(x)])); }
  v.history = v.history.filter((x) => x.date !== DATE).concat([h]).slice(-60); }
function pick(s) { return s && s.n ? { n: s.n, mean: s.mean, median: s.median, ex3: s.mean_ex_top3, days: s.days } : { n: 0 }; }
reg.updated = new Date().toISOString(); reg.lastRun = { date: DATE, rule: 'phase2-paired', mTests: M_TESTS, holm: FAM, goLiveMs: GOLIVE_MS, gate: GATE_NOTE, d3, autoPromote: RULE.AUTO_PROMOTE, wouldPromote, reentry, b9Blocked, demoted, demoteHeld, capped, oldRule: oldRule.length, b6Rejected, b6Retro,
  paired: Object.fromEntries(Object.entries(P2T).filter(([k]) => V[k].status === 'paper' || V[k].demotions?.some((d) => d.date === DATE) || Object.values(P2T[k]).some((t) => t.pass)).map(([k, x]) => [k, Object.fromEntries(Object.entries(x).map(([l, t]) => [l, brief(t)]))])), b9Gate: GATE ? Object.fromEntries(Object.entries(GATE.lanes || {}).map(([l, g]) => [l, g.open])) : null, born, promoted, flagged, days, trades: Object.fromEntries(Object.entries(data.lanes).map(([k, v]) => [k, v.length])) };
// ---- report ----
const L = [], fmt = (s) => (s && s.n ? `${s.mean} (n ${s.n}, ex-top3 ${s.mean_ex_top3}${s.open ? `, +${s.open} open` : ''})` : s?.open ? `- (${s.open} open)` : '-');
L.push(`# Paper strategy evolution ${DATE} (Asia/Dubai)${WHATIF ? ' [DRY WHAT-IF: go-live floor ignored]' : ''}`, '', `PAPER ONLY. Replay of every past alert with candles, paper fill model (3%/side, +1% hop non-SOL, 7% failure -> next bar, price-level stops fill at the level x the live-calibrated factor in paper/evolve/calib.json (Phase 1 D1, 21 Oct 2026; before: min(level, minute close) x 0.896, ~11 pts too harsh on stops), early cut checked on trade ticks where available else the minute low inside the window, 1 s landing inside the bar; TPs fill at the level; trades still inside their hold window are open, not scored). Exit levels (TP / trail / stops) are multiples of the RAW entry price (fee excluded), as in live paper; realised mult charges the fee on both sides. Replay scores from before 19 Oct 2026 (Dubai) used the old fee-inclusive basis (a 2x TP needed ~2.06x raw) and are not directly comparable. Train/holdout = alternate Dubai days, FIXED per date since 21 Oct 2026 (paper/evolve/days.json; a date never changes label).`, '', `**Promotion rule (per lane, Phase 2, 21 Oct 2026):** ${RULE.describeP2(RULE.P2, BASE, `promotion family ${famWin.length}, demotion family ${famLose.length}; ${M_TESTS} tests computed`)}. (Old 2026-10-19 holdout rule, ${RULE.describe(C, BASE)}: info only, ${oldRule.length} lane passes.) ex-top3 columns are for information only. Flags: worst-in-lane ${C.worstStreak} reviews in a row or < ${C.lowMean}x over ${C.lowMeanN}+ live trades -> flag only (never retired or deleted).`, '');
L.push(`Trades per lane: ${Object.entries(reg.lastRun.trades).map(([k, n]) => `${k} ${n}`).join(', ')}. Holdout days: ${LANES.map((l) => `${l} ${days[l]?.hold.join(',') || 'none'}`).join('; ')}.`, '');
const pfmt = (t) => (t && t.n ? `${t.diff >= 0 ? '+' : ''}${t.diff} (n ${t.n}/${t.days}d, CI ${t.ci[0]}..${t.ci[1]}, +days ${Math.round(100 * t.dayShare)}%, mean ${t.mean_v}${t.pass ? ', PASS' : ''})` : '-');
for (const lane of LANES) { L.push(`## ${lane}`, '', '| strategy | name | status | all | train | holdout | paired vs m3_exit after creation | live paper |', '|---|---|---|---|---|---|---|---|');
  const rows = Object.entries(V).filter(([k]) => !isRetired(k)).filter(([k, v]) => v.status === 'control' || born.includes(k) || v.status === 'paper' || (SCORES[k][lane].hold.mean > (base[lane]?.hold?.mean ?? 9)))
    .sort((a, b) => (SCORES[b[0]][lane].hold.mean ?? 0) - (SCORES[a[0]][lane].hold.mean ?? 0));
  for (const [k, v] of rows) { const s = SCORES[k][lane], lv = liveOf(lane, k); L.push(`| ${k}${born.includes(k) ? ' (new)' : ''} | ${v.label || NM.labelOf(k, v.params)} | ${v.status}${v.lanes.includes(lane) ? ' in lane' : ''}${v.flags.some((f) => f.lane === lane) ? ' FLAGGED' : ''} | ${fmt(s.all)} | ${fmt(s.train)} | ${fmt(s.hold)} | ${v.status === 'control' ? '-' : pfmt(tOf(k, lane))} | ${lv.n ? `${lv.mean} (n ${lv.n})` : '-'} |`); }
 if (lane === 'chan_a_both') L.push('', '**Note (Phase 1 D2, 21 Oct 2026): live chan_a_both figures for controls in reports before 21 Oct used the FINAL chan_a tag (look-ahead: second call usually came after the buy, on a pump; m3_exit 1.367 vs 0.961 when both were known at the buy). They are now based on the tag known at the buy (positions.sig_tag_buy, history re-tagged); ignore the old figures.**');
  if (lane === 'chan_a_both') L.push('', `chan_a_both = chan_a signals tagged 'both' as of entry + ${(data.chan_aBoth?.graceMs ?? 0) / 1e3} s grace (second source seen within the grace; entry when the second source is seen): ${data.chan_aBoth?.withinGrace ?? 0} mints (${(data.lanes.chan_a_both || []).length} with candles) of ${data.chan_aBoth?.finalBoth ?? 0} whose final tag is 'both' (later upgrades are not counted: look-ahead). Promotion rule as for every lane (Phase 2 paired test, see the rule above: >= ${RULE.P2.minPairs} paired coins vs ${BASE} on the same coins over >= ${RULE.P2.minDays} finished days, day-clustered CI of the mean difference wholly > 0 (Holm), positive on >= ${Math.round(RULE.P2.minDayShare * 100)}% of days, variant mean > ${RULE.P2.minMean.toFixed(2)}; the old 2026-10-19 replay-holdout rule is info only). Live paper column for controls = their chan_a-lane positions on these mints.`);
  if (lane === 'chan_b') { L.push('', 'chan_b by card type at entry (all replay trades): ' + Object.entries(V).filter(([, v]) => v.status === 'control').map(([k]) => `${k}: ` + Object.entries(SCORES[k].alpha.byTag).map(([g, x]) => `${g} ${x.n ? x.mean + '/' + x.n : '-'}`).join(' ')).join('; ')); }
  if (lane === 'chan_a') { L.push('', 'chan_a by tag known at entry (Phase 1 D2: \'both\' only if both ChanA calls were seen at or before the entry; the live chan_a_both figures before 21 Oct 2026 used the final tag and had look-ahead - ignore them): ' + Object.entries(V).filter(([, v]) => v.status === 'control').map(([k]) => `${k}: ` + Object.entries(SCORES[k].chan_a.byTag).map(([g, x]) => `${g} ${x.n ? x.mean + '/' + x.n : '-'}`).join(' ')).join('; ')); }
  L.push(''); }
L.push('## New variants', '', ...born.map((k) => `- ${k} (${V[k].label}): ${V[k].hypothesis}. params ${JSON.stringify(V[k].params)}`), '');
// A6 (31 Oct 2026, report text only): expected review run for a D3 expiry. RUN_WIN = observed evolve.js start window (Dubai, 21-30 Oct 2026).
const RUN_WIN = ['18:47', '18:58'], reviewOf = (ms) => { if (!Number.isFinite(ms)) return '-'; const d = new Date(ms + 4 * 3600e3), day = d.toISOString().slice(0, 10), tod = d.toISOString().slice(11, 16),
  next = new Date(ms + 4 * 3600e3 + 86400e3).toISOString().slice(0, 10); if (ms <= NOW) return 'this run'; return tod < RUN_WIN[0] ? `${day} run` : tod >= RUN_WIN[1] ? `${next} run` : `${day} run if it starts after ${d.toISOString().slice(11, 19)}, else ${next} run`; };
const tl = (t) => `paired +${t.diff} vs ${BASE}, n ${t.n} over ${t.days} days, CI ${t.ci[0]}..${t.ci[1]} (${t.ciMethod}), positive days ${Math.round(100 * t.dayShare)}%, mean ${t.mean_v}, ex-best-3 ${t.diff_ex_best3_info} (info)`;
L.push('## Promotions (Phase 2 paired rule)', '', `Holm families (family-wise alpha ${RULE.P2.alpha}, two-sided): promotion ${famWin.length} test(s)${famWin.length ? ': ' + FAM.win.map((x) => `${x.k}/${x.lane} p ${x.p} step ${x.step}/${x.K} at ${+x.alphaStep.toPrecision(3)} ${x.reject ? 'REJECT (pass)' : 'no'}`).join('; ') : ''}; demotion ${famLose.length} test(s)${famLose.length ? ': ' + FAM.lose.map((x) => `${x.k}/${x.lane} p ${x.p} step ${x.step}/${x.K} at ${+x.alphaStep.toPrecision(3)} ${x.reject ? 'REJECT (early stop)' : 'no'}`).join('; ') : ''}.`, '', ...(RULE.AUTO_PROMOTE ? [] : ['**automatic promotion is OFF** (`paper/evolve/rule.js` AUTO_PROMOTE = false). Would promote (NOT applied):', ...(wouldPromote.length ? wouldPromote.map((p) => `  - ${p.k} in ${p.lane}: ${tl(p.t)}`) : ['  - none']), '']),
  ...(promoted.length ? promoted.map((p) => `- ${p.k} (${V[p.k].label}) -> paper in ${p.lane}: ${tl(p.t)}`) : ['- none promoted']),
  ...(capped.length ? ['Passed but not promoted (8-variant cap):', ...capped.map((p) => `  - ${p.k} in ${p.lane}: ${tl(p.t)}`)] : []), '',
  '## D3 (exploring clock, early stop, expiry)', '', `Rule: ${RULE.P2.exploreDays}-day exploring window from paper entry per lane; proven on a pass (gate open); early stop 'demoted' only if the CI is wholly < 0 with >= ${RULE.P2.demoteMinPairs} coins / ${RULE.P2.demoteMinDays} finished days (gate open); 'expired-unproven' at ${RULE.P2.exploreDays} days; stops new entries only. D5/A7 excluded. Times Asia/Dubai.`,
  `Expected review = the first daily run after the expiry moment (PASS_RULE: an expiry takes effect at the first evolve run after the exact time). Runs have started (evolve.js clock) between ${RUN_WIN[0]} and ${RUN_WIN[1]} Dubai (21-30 Oct 2026), so an expiry inside that window lands on that day's run or the next one.`,
  '| variant | lane | state | entered paper | expires | gate | paired test (eligible finished days) | action |', '|---|---|---|---|---|---|---|---|',
  ...d3.map((x) => `| ${x.k} | ${x.lane} | ${x.state} | ${dubai(x.enteredMs)} | ${x.state === 'proven' || x.action === 'proven' ? '- (proven)' : `${dubai(x.expiresMs)} (review: ${reviewOf(x.expiresMs)})`} | ${x.gateOpen ? 'open' : 'closed'} | ${x.t.n ? `${x.t.diff >= 0 ? '+' : ''}${x.t.diff}, n ${x.t.n}/${x.t.days}d, CI ${x.t.ci[0]}..${x.t.ci[1]}` : `none (${(x.t.why || []).slice(0, 1).join('')})`} | ${x.action}: ${x.why} |`), '',
  ...(demoted.length ? demoted.map((d) => `- STOPPED: ${d.k} (${V[d.k].label}) in ${d.lane} -> ${d.verdict}: ${d.why} (new entries stop; open positions run to their exit; nothing deleted)`) : ['- no lane stopped this run']), '',
  '## B6 near-copy check', '', `Rule: a generated variant is dropped when its per-coin replay results match an existing variant's (mean |diff| <= ${RULE.B6.maxMad}x per coin and correlation >= ${RULE.B6.minRho}, >= ${RULE.B6.minN} common coins). This run: ${b6Evals} proposals checked, ${b6Rejected.length} rejected.`,
  ...b6Rejected.map((x) => `  - ${x.proposal}: ${x.label} ~ ${x.nearCopyOf} (mad ${x.mad}, rho ${x.rho}, n ${x.n})`),
  `Existing variants the rule would have rejected (near-copy of an earlier one, info): ${b6Retro.length ? b6Retro.map((x) => `${x.k} [${x.status}] ~ ${x.nearCopyOf} (mad ${x.mad}, rho ${x.rho})`).join('; ') : 'none'}.`, '',
  `**B9 lane gate** (\`paper/evolve/b9gate.json\`, ${GATE_NOTE}; refreshed by run.sh before evolve, > ${RULE.GATE_MAX_AGE_H} h old = closed; a type needs >= ${RULE.GATE_MIN_COINS} distinct live coins): promotion and early demotion are off where the lane or type is closed (replay vs live within ${RULE.B9_MAX_GAP_PTS} points, same coins). ` +
  (GATE ? Object.entries(GATE.lanes || {}).map(([l, g]) => `${l} ${g.open ? 'open' : 'CLOSED'} (${g.basis} gap ${g.gapPts}; types: ${Object.entries(g.types || {}).map(([t, x]) => `${t} ${x.open ? 'open' : 'closed'} ${x.gapPts ?? '-'}`).join(', ')})`).join('; ') : '') + '.',
  ...(reentry.length ? [`Pass the paired rule but were demoted / expired-unproven in that lane before, so NOT re-promoted: ${RULE.REENTRY_LABEL}:`, ...reentry.map((p) => `  - ${p.k} in ${p.lane} (was ${p.was}; paired +${p.margin} vs ${BASE}, CI low ${p.ciLo}): ${RULE.REENTRY_LABEL}`), ''] : []),
  ...(b9Blocked.length ? ['Pass the paired rule but the lane or strategy type is B9-closed (not promoted):', ...b9Blocked.map((p) => `  - ${p.k} [${p.type}] in ${p.lane} (paired +${p.margin} vs ${BASE}, CI low ${p.ciLo})`)] : []), '',
  ...(() => { let h = null; try { h = JSON.parse(fs.readFileSync(path.join(D, 'paper-health.json'), 'utf8')).rpcBudget; } catch {} // follow-up 2: RPC/API budget watch
    return ['## RPC / API budget (paper trader)', '', h ? `${h.day}: ${h.total} calls so far today = **${h.pct}%** of ${h.budget}/day${h.warn ? ' **WARNING: at or above ' + h.warnAtPct + '%**' : ''} (RPC ${h.rpc}, of which slow poll ${h.slowPoll}; DexScreener ${h.dexscreener}; quote-price API ${h.quotePx}; RPC hard cap ${h.rpcHardCap}/day).` : 'not available (paper-health.json has no rpcBudget yet).', '']; })());
// moonshot_ts45 / moonshot_ts45_tight4 (user approved 23 Oct 2026 02:04 Dubai): INFO-ONLY comparison vs moonshot (replay on the D3-eligible coins,
// and live paper via msvar.js incl. the chan_a final-tag 'both' split). No rule reads it; their judging is the paired rule + D3 vs m3_exit above.
try { const MSV = require('./msvar'), ks = Object.keys(MSV.VARIANTS).filter((k) => V[k] && !isRetired(k) && SCORES[k] && SCORES[MSV.BASE]);
  if (ks.length) { const tf = (t) => (t && t.n ? `${t.diff >= 0 ? '+' : ''}${t.diff} (n ${t.n}/${t.days}d, ${t.mean_v} vs ${t.mean_b}, CI ${t.ci[0]}..${t.ci[1]}, +days ${t.dayShare == null ? '-' : Math.round(100 * t.dayShare) + '%'})` : '-');
    L.push('## moonshot_ts45 / moonshot_ts45_tight4 vs moonshot (INFO ONLY, replay; not part of any rule)', '', 'Replay on the same eligible coins as their D3 test (go-live onward, finished days, final results), paired vs moonshot instead of m3_exit; day-clustered t 95 % CI, single test (info).', '', '| variant | lane | paired vs moonshot (replay) |', '|---|---|---|');
    for (const k of ks) for (const lane of MSV.LANES) L.push(`| ${MSV.VARIANTS[k].name} | ${lane} | ${tf(RULE.pairedTest(SCORES[k][lane].rows, SCORES[MSV.BASE][lane].rows, selOf(V[k]), { tag: `${k}|${lane}|vs-moonshot`, minPairs: 0, minDays: 0 }))} |`);
    L.push(''); let pdb2 = null; try { pdb2 = new DatabaseSync(path.join(D, 'paper.db'), { readOnly: true }); L.push(...MSV.evolveSection(pdb2, V, DATE)); } finally { try { pdb2?.close(); } catch {} } } }
catch (e) { L.push(`(moonshot_ts45 info section not available: ${e.message})`, ''); }
const manual = Object.entries(V).filter(([k, v]) => v.manualPromotion && !isRetired(k)).map(([k, v]) => `- ${k} [${v.lanes.join(',')}]: promoted manually by the user on ${v.manualPromotion.date} (${v.manualPromotion.note || 'manual'}), not by the rule`);
if (manual.length) L.push('## Manual paper promotions (user decision, not by the rule)', '', ...manual, '');
const allFlags = Object.entries(V).filter(([k]) => !isRetired(k)).flatMap(([k, v]) => v.flags.map((f) => ({ k, ...f })));
if (RETIRED.size) L.push('## Retired by the user (no new paper entries; open positions finish; never re-tested, re-proposed or used as parents; rows kept)', '', ...[...RETIRED].map((k) => { const r = (reg.retired || []).find((x) => x.code === k) || {}; return `- ${k} (${V[k]?.label || NM.labelOf(k, V[k]?.params)}): retired ${r.date || '?'}${r.archive ? `, archive ${r.archive}` : ''}`; }), '');
L.push('## Flagged for deletion (recommendation only; they keep running in paper; only the user deletes)', '', ...(allFlags.length ? allFlags.map((f) => `- ${f.k} [${f.lane}] since ${f.date}: ${f.reason}`) : ['- none']), '');
L.push(`Paper variants now (${nPaper()}/${reg.maxPaperVariants}${EXP_CAP ? `, incl. ${EXP_NAMES.join(' + ')}` : ''}): ${Object.entries(V).filter(([, v]) => v.status === 'paper').map(([k, v]) => `${k} [${v.lanes.join(',')}]`).join(', ') || 'none'}.`);
L.push('', `Limits: candle replay (1-minute bars, wick filter), not tick data; few days so train/holdout splits are small; many variants tested against the same holdout days (multiple comparisons); the chan_a and chan_b lanes have few days of signals; chan_a_both is a small subset of chan_a (promotion needs >= ${RULE.P2.minPairs} paired coins over >= ${RULE.P2.minDays} finished days after the variant's creation, so none is possible until enough both-tagged signals accumulate).`);
const best = (lane) => { const e = Object.entries(SCORES).filter(([k]) => V[k].status !== 'control' && !isRetired(k)).sort((a, b) => (b[1][lane].hold.mean ?? 0) - (a[1][lane].hold.mean ?? 0))[0]; return e ? `${e[0]} ${e[1][lane].hold.mean ?? '-'}` : '-'; };
const one = `${DATE} evolve: ${RULE.AUTO_PROMOTE ? 'Phase 2 paired rule, ' : `promotions OFF (${wouldPromote.length} would pass), `}${born.length} new (B6 rejected ${b6Rejected.length}), ${promoted.length} promoted${promoted.length ? ` (${promoted.map((p) => `${p.k}->${p.lane}`).join(', ')})` : ''}, ${demoted.length} demoted${demoted.length ? ` (${demoted.map((d) => `${d.k}x${d.lane}`).join(', ')})` : ''}, ${b9Blocked.length} B9-blocked, ${reentry.length ? `${reentry.length} ${RULE.REENTRY_LABEL} (${reentry.map((p) => `${p.k}->${p.lane}`).join(', ')}), ` : ''}${nPaper()} paper variants, flagged ${allFlags.length ? allFlags.map((f) => `${f.k}[${f.lane}]: ${f.reason}`).join('; ') : 'none'}; best holdout vs ${BASE}: ${LANES.map((l) => `${l} ${best(l)} vs ${base[l]?.hold?.mean ?? '-'}`).join(' | ')}`;
console.log(L.join('\n')); console.log('\n' + one); console.log(`(${((Date.now() - t0) / 1e3).toFixed(1)} s${DRY ? ', DRY: nothing written' : ''})`);
if (!DRY) { fs.writeFileSync(REG + '.tmp', JSON.stringify(reg, null, 1)); fs.renameSync(REG + '.tmp', REG); DAYS.save(DAYS_FILE, DSTORE);
  fs.writeFileSync(path.join(D, `evolve_${DATE}.md`), L.join('\n') + '\n'); fs.writeFileSync(path.join(D, 'evolve_latest.txt'), one + '\n'); }
