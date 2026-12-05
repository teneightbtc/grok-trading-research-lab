'use strict';
// PAPER-ONLY (Phase 1 D1, 2026-10-21): FIXED, persisted train/holdout day labels per lane (paper/evolve/days.json).
// Before: labels came from each day's position in the list of days that still had candles (1st, 3rd, ... = train), so they would flip as
// candles older than 14 days are deleted. Now a date keeps the label it was first given forever. Seeded from the 20 Oct 2026 evolve run
// (registry.lastRun.days, the labels every review so far used). A new date gets the opposite of the latest labeled date before it in that
// lane (= the old alternation while no day is missing); a date earlier than every labeled one gets the opposite of the earliest.
const fs = require('fs');
/** store = {lane: {date: 'train'|'hold'}} (mutated); dates = dates with data in the lane -> {train:[...], hold:[...]} over those dates */
function label(store, lane, dates) {
  const m = (store[lane] = store[lane] || {}), flip = (x) => (x === 'train' ? 'hold' : 'train');
  for (const d of [...new Set(dates)].sort()) { if (m[d]) continue; const known = Object.keys(m).sort();
    const prev = known.filter((k) => k < d).pop(); m[d] = prev ? flip(m[prev]) : known.length ? flip(m[known[0]]) : 'train'; }
  const ds = [...new Set(dates)].sort(); return { train: ds.filter((d) => m[d] === 'train'), hold: ds.filter((d) => m[d] === 'hold') };
}
function seedFromLastRun(lastRunDays) { const st = {}; for (const [lane, v] of Object.entries(lastRunDays || {})) { st[lane] = {};
  for (const d of v.train || []) st[lane][d] = 'train'; for (const d of v.hold || []) st[lane][d] = 'hold'; } return st; }
function load(file, reg) { try { return JSON.parse(fs.readFileSync(file, 'utf8')).lanes; } catch { return seedFromLastRun(reg?.lastRun?.days); } }
function save(file, store) { fs.writeFileSync(file + '.tmp', JSON.stringify({ note: 'FIXED train/holdout day labels per lane (Asia/Dubai dates). Never relabel a date. See paper/evolve/days.js and PASS_RULE.md 21 Oct 2026.', updated: new Date().toISOString(), lanes: store }, null, 1)); fs.renameSync(file + '.tmp', file); }
module.exports = { label, seedFromLastRun, load, save };
