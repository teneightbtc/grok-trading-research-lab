'use strict';
// MS shared stats (23 Oct 2026, frozen with the PASS_RULE pre-registration). Pure functions, no I/O.
function lgamma(x) { const c = [76.18009172947146, -86.50532032941677, 24.01409824083091, -1.231739572450155, 0.1208650973866179e-2, -0.5395239384953e-5];
  let y = x, t = x + 5.5; t -= (x + 0.5) * Math.log(t); let s = 1.000000000190015; for (const k of c) s += k / ++y; return -t + Math.log(2.5066282746310005 * s / x); }
function betacf(a, b, x) { let qab = a + b, qap = a + 1, qam = a - 1, c = 1, d = 1 - qab * x / qap; if (Math.abs(d) < 1e-30) d = 1e-30; d = 1 / d; let h = d;
  for (let m = 1; m <= 300; m++) { const m2 = 2 * m; let aa = m * (b - m) * x / ((qam + m2) * (a + m2)); d = 1 + aa * d; if (Math.abs(d) < 1e-30) d = 1e-30; c = 1 + aa / c; if (Math.abs(c) < 1e-30) c = 1e-30; d = 1 / d; h *= d * c;
    aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2)); d = 1 + aa * d; if (Math.abs(d) < 1e-30) d = 1e-30; c = 1 + aa / c; if (Math.abs(c) < 1e-30) c = 1e-30; d = 1 / d; const del = d * c; h *= del; if (Math.abs(del - 1) < 3e-14) break; } return h; }
function ibeta(x, a, b) { if (x <= 0) return 0; if (x >= 1) return 1; const bt = Math.exp(lgamma(a + b) - lgamma(a) - lgamma(b) + a * Math.log(x) + b * Math.log(1 - x));
  return x < (a + 1) / (a + b + 2) ? bt * betacf(a, b, x) / a : 1 - bt * betacf(b, a, 1 - x) / b; }
/** Student t CDF */
function tCdf(t, df) { const x = df / (df + t * t), p = 0.5 * ibeta(x, df / 2, 0.5); return t >= 0 ? 1 - p : p; }
function tInv(p, df) { let lo = -1e3, hi = 1e3; for (let i = 0; i < 200; i++) { const m = (lo + hi) / 2; if (tCdf(m, df) < p) lo = m; else hi = m; } return (lo + hi) / 2; }
/** day-clustered (CR1) mean of v over rows {day, v}: {n, days, mean, se, t, df, p2 (two-sided), lo95, hi95} */
function clusteredMean(rows, key = 'v') { const n = rows.length; if (!n) return { n: 0 }; const mean = rows.reduce((a, r) => a + r[key], 0) / n, g = {};
  for (const r of rows) g[r.day] = (g[r.day] || 0) + (r[key] - mean); const G = Object.keys(g).length; if (G < 2) return { n, days: G, mean };
  const se = Math.sqrt(G / (G - 1) * Object.values(g).reduce((a, s) => a + s * s, 0)) / n, df = G - 1, t = se > 0 ? mean / se : (mean > 0 ? Infinity : mean < 0 ? -Infinity : 0);
  const p2 = isFinite(t) ? 2 * (1 - tCdf(Math.abs(t), df)) : 0, q = tInv(0.975, df); return { n, days: G, mean, se, t, df, p2, lo95: mean - q * se, hi95: mean + q * se }; }
/** Holm step-down over {name: p}; alpha family-wise -> {name: {p, rank, thr, reject}} */
function holm(ps, alpha = 0.05) { const e = Object.entries(ps).sort((a, b) => a[1] - b[1]), K = e.length, out = {}; let stop = false;
  e.forEach(([k, p], i) => { const thr = alpha / (K - i); const rej = !stop && p <= thr; if (!rej) stop = true; out[k] = { p, rank: i + 1, thr, reject: rej }; }); return out; }
/** mulberry32 */
function rng(seed) { let a = seed >>> 0; return () => { a |= 0; a = (a + 0x6D2B79F5) | 0; let t = Math.imul(a ^ (a >>> 15), 1 | a); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }; }
/** day-block bootstrap of the mean of r[key] (resample whole days with replacement): {mean, lo95, hi95, p_le0 (share of boot means <= 0), B} */
function dayBootstrap(rows, key = 'v', B = 10000, seed = 20261023) { const by = {}; for (const r of rows) (by[r.day] = by[r.day] || []).push(r[key]); const D = Object.values(by), R = rng(seed), m = [];
  if (!rows.length) return { n: 0 }; for (let b = 0; b < B; b++) { let s = 0, n = 0; for (let i = 0; i < D.length; i++) { const d = D[Math.floor(R() * D.length)]; for (const x of d) { s += x; n++; } } m.push(s / n); }
  m.sort((a, b) => a - b); const mean = rows.reduce((a, r) => a + r[key], 0) / rows.length, ple0 = m.filter((x) => x <= 0).length / B;
  return { n: rows.length, days: D.length, mean, lo95: m[Math.floor(0.025 * B)], hi95: m[Math.ceil(0.975 * B) - 1], p2: Math.min(1, 2 * Math.min(ple0, 1 - ple0)), B }; }
function ranks(a) { const idx = a.map((v, i) => [v, i]).sort((x, y) => x[0] - y[0]), r = new Array(a.length); let i = 0;
  while (i < idx.length) { let j = i; while (j + 1 < idx.length && idx[j + 1][0] === idx[i][0]) j++; for (let k = i; k <= j; k++) r[idx[k][1]] = (i + j) / 2 + 1; i = j + 1; } return r; }
function pearson(x, y) { const n = x.length, mx = x.reduce((a, b) => a + b, 0) / n, my = y.reduce((a, b) => a + b, 0) / n; let sxy = 0, sx = 0, sy = 0;
  for (let i = 0; i < n; i++) { sxy += (x[i] - mx) * (y[i] - my); sx += (x[i] - mx) ** 2; sy += (y[i] - my) ** 2; } return sx > 0 && sy > 0 ? sxy / Math.sqrt(sx * sy) : 0; }
const spearman = (x, y) => pearson(ranks(x), ranks(y));
/** AUC of score s for binary y (ties 0.5) */
function auc(s, y) { const r = ranks(s), P = y.filter(Boolean).length, N = y.length - P; if (!P || !N) return null; let sr = 0; y.forEach((v, i) => { if (v) sr += r[i]; }); return (sr - P * (P + 1) / 2) / (P * N); }
const brier = (p, y) => p.reduce((a, v, i) => a + (v - (y[i] ? 1 : 0)) ** 2, 0) / p.length;
const quantile = (a, q) => { const s = [...a].sort((x, y) => x - y); if (!s.length) return null; const h = (s.length - 1) * q, lo = Math.floor(h); return s[lo] + (s[Math.min(lo + 1, s.length - 1)] - s[lo]) * (h - lo); };
/** difference of means y|top - y|rest with day-clustered CR1 SE (OLS of y on the top indicator): rows {day, top(bool), y} */
function clusteredDiff(rows) { const n = rows.length, nt = rows.filter((r) => r.top).length; if (!nt || nt === n) return { n, n_top: nt };
  const mt = rows.filter((r) => r.top).reduce((a, r) => a + r.y, 0) / nt, mr = rows.filter((r) => !r.top).reduce((a, r) => a + r.y, 0) / (n - nt), pb = nt / n, g = {}; let sxx = 0;
  for (const r of rows) { const x = (r.top ? 1 : 0) - pb, e = r.y - (r.top ? mt : mr); sxx += x * x; g[r.day] = (g[r.day] || 0) + x * e; }
  const G = Object.keys(g).length, diff = mt - mr; if (G < 2) return { n, n_top: nt, days: G, diff, top_mean: mt, rest_mean: mr };
  const se = Math.sqrt(G / (G - 1) * Object.values(g).reduce((a, s) => a + s * s, 0)) / sxx, df = G - 1, q = tInv(0.975, df), t = diff / se;
  return { n, n_top: nt, days: G, diff, top_mean: mt, rest_mean: mr, se, t, df, p2: 2 * (1 - tCdf(Math.abs(t), df)), lo95: diff - q * se, hi95: diff + q * se }; }
module.exports = { clusteredDiff, tCdf, tInv, clusteredMean, holm, rng, dayBootstrap, spearman, auc, brier, quantile, ranks };
