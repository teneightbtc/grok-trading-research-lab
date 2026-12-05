#!/usr/bin/env node
'use strict';
// PAPER-ONLY C2 size-aware cost model (Phase 3/4 entry part 2, 21 Oct 2026; paper/PASS_RULE.md). REPORTING ONLY: the live fill model
// (strategies.json fill.feePerSide = flat 3 %/side, + quotes.hopFeePerSide 1 % for non-SOL quotes), the strategies and the PASS rule are
// unchanged, and nothing here ever trades (no wallet, no keys, no transactions).
//
// cost per side (fraction of the trade) = FIXED_SOL / sizeSol + poolFee(mcap in SOL) [+ HOP for a non-SOL quote, as now]
//  - poolFee: pump.fun's published PumpSwap schedule for SOL-paired canonical pools (https://pump.fun/docs/fees, read 21 Oct 2026):
//    total fee by market cap in SOL (price in SOL x 1e9 tokens). The bonding curve is 1.25 %; non-canonical pools are taken at 1.25 % too
//    (conservative; their real fee varies by venue).
//  - FIXED_SOL = 0.000875 SOL per side: derived from the EXISTING model so C2 reproduces it at the current size. The flat 3 %/side at 0.05 SOL
//    on a bottom-tier (1.25 %) coin leaves 1.75 % x 0.05 SOL = 0.000875 SOL for network fee + priority fee + tip. Token-account rent
//    (~0.00204 SOL) is refunded when the account is closed after the full sell, so it is not a cost here.
//  - UNCALIBRATED (Dobby fix, 21 Oct 2026): FIXED_SOL is back-solved from the flat 3 % assumption, not measured. Calibration waits on the user's
//    tiny real trades. Every report line says so.
//  - PRICE IMPACT (Dobby fix, 21 Oct 2026): where the paper buy fill recorded the pool's quote reserve at entry (paper.db fills.quote_r,
//    quote units; ~99 % of m3_exit/steady fills), impact per side at a trade of q quote units is the constant-product figure
//        impact(q) = q / (Q + q),   q = sizeSol / (SOL per quote at entry),  Q = quote reserve at the entry fill
//    applied on the buy AND the sell side with the same entry Q (the reserve at exit is not modelled: for losers it has shrunk, so their sell
//    impact is understated). The closed paper multiple already contains the impact of its own 0.05 SOL fill, so it is first divided out:
//        mult_C2(S) = mult / ((1 - flat)^2 (1 - impact(q_0.05))^2) x (1 - cost_buy)(1 - cost_sell)(1 - impact(q_S))^2
//    CLMM/DLMM fills (bins walked, no single reserve) and fills without a reserve get NO impact term and are counted as such; their larger
//    size figures are optimistic.
// Usage: node paper/costmodel.js [--json] [--sizes 0.05,0.1,0.25,0.5,1]
require('../lib/node22');
const path = require('path');
const TIERS_SOL = [[0, 0.0125], [420, 0.012], [1470, 0.0115], [2460, 0.011], [3440, 0.0105], [4420, 0.01], [9820, 0.0095], [14740, 0.009], [19650, 0.0085], [24560, 0.008],
  [29470, 0.0075], [34380, 0.007], [39300, 0.0065], [44210, 0.006], [49120, 0.0055], [54030, 0.00525], [58940, 0.005], [63860, 0.00475], [68770, 0.0045], [73681, 0.00425],
  [78590, 0.004], [83500, 0.00375], [88400, 0.0035], [93330, 0.00325], [98240, 0.003]];
const FLAT = 0.03, HOP = 0.01, BASE_SIZE = 0.05, FIXED_SOL = +((FLAT - TIERS_SOL[0][1]) * BASE_SIZE).toFixed(9);
/** pool fee fraction for a market cap in SOL (unknown -> bottom tier 1.25 %) */
function poolFee(mcapSol) { if (!(mcapSol > 0)) return TIERS_SOL[0][1]; let f = TIERS_SOL[0][1]; for (const [lo, v] of TIERS_SOL) if (mcapSol >= lo) f = v; return f; }
/** cost per side (fraction) */
const costPerSide = ({ sizeSol, mcapSol, nonSol }) => FIXED_SOL / sizeSol + poolFee(mcapSol) + (nonSol ? HOP : 0);
/** re-price a closed paper multiple (charged at the flat model) under C2 at sizeSol: gross = mult / (1 - flat)^2; exit mcap ~ entry mcap x gross */
/** constant-product price impact of q quote units into a pool with quote reserve Q (null when Q unknown) */
const impact = (q, Q) => (Q > 0 && q >= 0 ? q / (Q + q) : null);
const UNCAL = 'UNCALIBRATED: the fixed SOL cost is back-solved from the flat 3 % assumption; calibration waits on the user\'s tiny real trades';
const IMPACT_CAVEAT = 'impact grows with trade size relative to pool liquidity, so figures for larger sizes and low-mcap coins are optimistic';
/** opts.qReserve (quote reserve at entry, quote units) + opts.qSolPer (SOL per quote unit, 1 for SOL) -> impact term; else none */
function adjustMult(mult, { sizeSol, mcapSol, nonSol, qReserve = null, qSolPer = 1 }) { const f0 = FLAT + (nonSol ? HOP : 0);
  const i0 = impact(BASE_SIZE / (qSolPer || 1), qReserve), iS = impact(sizeSol / (qSolPer || 1), qReserve);
  const gross = mult / (1 - f0) ** 2 / (i0 != null ? (1 - i0) ** 2 : 1);
  const cb = costPerSide({ sizeSol, mcapSol, nonSol }), cs = costPerSide({ sizeSol, mcapSol: mcapSol > 0 ? mcapSol * gross : null, nonSol });
  return gross * Math.max(0, 1 - cb) * Math.max(0, 1 - cs) * (iS != null ? (1 - iS) ** 2 : 1); }
module.exports = { TIERS_SOL, FIXED_SOL, FLAT, HOP, BASE_SIZE, poolFee, costPerSide, adjustMult, impact, UNCAL, IMPACT_CAVEAT };
if (require.main === module) {
  const { DatabaseSync } = require('node:sqlite'), arg = (k, d) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : d; };
  const sizes = arg('--sizes', '0.05,0.1,0.25,0.5,1').split(',').map(Number), D = process.env.PAPER_DATA || path.join(__dirname, '..', 'data');
  const WSOL = 'So11111111111111111111111111111111111111112', db = new DatabaseSync(path.join(D, 'paper.db'), { readOnly: true });
  const rows = db.prepare(`SELECT COALESCE(p.lane,'lane1_2nd_va') lane, p.strategy, p.mult, p.entry_px, p.q_sol_entry, p.quote_mint,
      (SELECT f.quote_r FROM orders o JOIN fills f ON f.order_id=o.id AND f.landed=1 WHERE o.pos_id=p.id AND o.side='buy' AND o.status='filled' ORDER BY f.ts_ms LIMIT 1) q_res
    FROM positions p WHERE p.mode='live' AND p.status='closed' AND p.mult IS NOT NULL AND p.parent_id IS NULL AND p.strategy IN ('m3_exit','steady') AND p.entry_px > 0`).all(); db.close();
  const mean = (a) => (a.length ? a.reduce((s, x) => s + x, 0) / a.length : null), med = (a) => { const s = [...a].sort((x, y) => x - y); return s.length ? s[s.length >> 1] : null; }, r4 = (x) => (x == null ? null : +x.toFixed(4));
  const out = { label: UNCAL, impactCaveat: IMPACT_CAVEAT, fixedSolPerSide: FIXED_SOL, flatNow: FLAT, hop: HOP, tiers: TIERS_SOL, lanes: {} };
  for (const r of rows) { const nonSol = !!r.quote_mint && r.quote_mint !== WSOL, mc = r.entry_px * (r.q_sol_entry || 1) * 1e9, ms = mc > 1 && mc < 1e7 ? mc : null, k = `${r.lane}|${r.strategy}`;
    const o = out.lanes[k] = out.lanes[k] || { n: 0, withImpact: 0, impact005: [], impact1: [], mcapSol: [], now: [], bySize: Object.fromEntries(sizes.map((s) => [s, { mult: [], cost: [] }])) };
    const qRes = r.q_res > 0 ? r.q_res : null, qsp = r.q_sol_entry || 1; o.n++; if (qRes) { o.withImpact++; o.impact005.push(impact(0.05 / qsp, qRes)); o.impact1.push(impact(1 / qsp, qRes)); }
    if (ms) o.mcapSol.push(ms); o.now.push(r.mult); for (const s of sizes) { o.bySize[s].mult.push(adjustMult(r.mult, { sizeSol: s, mcapSol: ms, nonSol, qReserve: qRes, qSolPer: qsp })); o.bySize[s].cost.push(costPerSide({ sizeSol: s, mcapSol: ms, nonSol })); } }
  for (const o of Object.values(out.lanes)) { o.impactMedian = { at005: r4(med(o.impact005)), at1: r4(med(o.impact1)) }; delete o.impact005; delete o.impact1; o.mcapSolMedian = r4(med(o.mcapSol)); o.poolFeeAtMedian = poolFee(o.mcapSolMedian); delete o.mcapSol; o.meanNow = r4(mean(o.now)); delete o.now;
    for (const s of sizes) { const b = o.bySize[s]; o.bySize[s] = { mean: r4(mean(b.mult)), costPerSide: r4(mean(b.cost)) }; } }
  if (process.argv.includes('--json')) { console.log(JSON.stringify(out, null, 1)); return; } // return, not process.exit: exit truncates piped output at 64 KB
  const L = [`C2 size-aware cost model - ${UNCAL}. PAPER ONLY, reporting only; the live fill model stays flat ${FLAT * 100}%/side + ${HOP * 100}% hop for non-SOL.`,
    `  cost/side = ${FIXED_SOL} SOL / size + pump.fun pool fee by mcap (1.25% < 420 SOL ... 0.30% >= 98,240 SOL) [+ ${HOP * 100}% hop non-SOL] + impact q/(Q+q) per side (Q = pool quote reserve at the entry fill). At 0.05 SOL, bottom tier = ${((FIXED_SOL / 0.05 + 0.0125) * 100).toFixed(2)}% (= today's flat model).`,
    `  fees per side at a bottom-tier coin (UNCALIBRATED; excl. impact - ${IMPACT_CAVEAT}): ${sizes.map((s) => `${s} SOL ${((FIXED_SOL / s + 0.0125) * 100).toFixed(2)}%`).join(', ')}`,
    `  closed live paper (m3_exit, steady): mean mult now -> under C2 at each size (mean fee/side excl. impact). UNCALIBRATED. Rows without a reserve get no impact term: ${IMPACT_CAVEAT}.`];
  for (const [k, o] of Object.entries(out.lanes)) L.push(`  ${k}: n ${o.n} (impact term on ${o.withImpact}), median mcap ${o.mcapSolMedian ?? '-'} SOL (pool fee ${(o.poolFeeAtMedian * 100).toFixed(2)}%), median impact/side 0.05 SOL ${o.impactMedian.at005 == null ? '-' : (o.impactMedian.at005 * 100).toFixed(2) + '%'}, 1 SOL ${o.impactMedian.at1 == null ? '-' : (o.impactMedian.at1 * 100).toFixed(2) + '%'}, now ${o.meanNow} | ${sizes.map((s) => `${s}: ${o.bySize[s].mean} (${(o.bySize[s].costPerSide * 100).toFixed(2)}%)${o.withImpact < o.n ? ' [UNCALIBRATED; ' + (o.n - o.withImpact) + ' rows without impact: optimistic]' : ' [UNCALIBRATED]'}`).join(' | ')}`);
  console.log(L.join('\n'));
}
