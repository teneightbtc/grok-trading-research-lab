'use strict';
// PAPER-ONLY variant jev_p3 (22 Oct 2026, paper/PASS_RULE.md "variant jev_p3"; replaces jev_m3 at its go-live, staged OFF until then).
// Jev (TypeSafe System One, POST /v1/systemone) answers two open yes/no PROBABILITY questions (question type 'noul': the reply is P(yes)):
//   entry: buy when P(yes) clears the pre-registered entry rule (experiments.json jevp3.entryRule; PASS_RULE amended 22 Oct 13:37 Dubai, user approved:
//          P(yes) >= the 80th percentile (nearest rank) of the previous 200 ok jev_p3 entry answers; P(yes) > 0.38 for the first 200; with no rule
//          configured the default is P(yes) > 0.50); 'would take at 0.50' and the answer's percentile are logged as info columns;
//   exit (every minute from minute 1 to 14 while held): sell when P(yes) > 0.50 ; sold at minute 15 regardless.
// Neither question mentions the m3_exit plan (that framing biased jev_m3 toward skip / sell).
// Safety: the $5 / Dubai day hard cap is SHARED with jev_m3 (one jev_calls table, one sum), 5 s timeout; over the cap, timeout, HTTP error or an
// invalid reply -> the m3_exit decision (entry: take; exit: hold while < 3 real minutes since the buy fill, sell from 3 minutes), tagged fallback.
// Every call is logged to paper.db jev_calls with the exact state_json, P(yes), a completeness score and the null fields; follow-up marks
// (x5 / x15 / x60 for entries, x_end / x_best / x_worst for exits) are written later by the trader through mark*().
// The API key is read from process.env.JEV_API_KEY or a local env file (JEV_API_KEY=...) and is never logged.
const crypto = require('crypto'), fs = require('fs'), J = require('./jev');
const ENDPOINT = J.ENDPOINT, MODEL = 'jev-1.13.0', PROMPT_VERSION = 'jev_p3-p1', VARIANT = 'jev_p3';
const PRICE_PER_INPUT_TOKEN = J.PRICE_PER_INPUT_TOKEN, CAP_USD = 5, TIMEOUT_MS = 5000, DATA_WAIT_MS = 10000;
const CHECKPOINTS_MIN = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14], CAP_MIN = 15, M3_EXIT_MIN = 3;
const BUY_IF_P_ABOVE = 0.5, SELL_IF_P_ABOVE = 0.5, HIT_X = 1.06, HORIZONS_MIN = [5, 15, 60];
// entry rule (fix 5, user approved 22 Oct 13:37 Dubai): read from experiments.json jevp3.entryRule; absent -> fixed P(yes) > 0.50
const ENTRY_RULE_DEFAULT = Object.freeze({ type: 'fixed', above: BUY_IF_P_ABOVE });
const ENTRY_RULE_P3 = Object.freeze({ type: 'rank', pct: 0.8, window: 200, warmupAbove: 0.38 }); // the pre-registered jev_p3 rule (PASS_RULE.md)
const Q = {
  entry: { type: 'noul',
    instructions: 'If I enter now, what is the probability this token makes me money after about 6% round-trip costs?',
    criteria: { true: 'Entering now ends in a profit after about 6% round-trip costs.', false: 'Entering now ends at or below break-even after about 6% round-trip costs.' } },
  exit: { type: 'noul',
    instructions: 'Given the momentum and on-chain numbers, what is the probability that selling now gives a better result than continuing to hold?',
    criteria: { true: 'Selling now gives a better result than continuing to hold.', false: 'Continuing to hold gives a better result than selling now.' } } };
const ACTIONS = { entry: ['take', 'skip'], exit: ['sell', 'hold'] };
const PROMPT_HASH = crypto.createHash('sha256').update(JSON.stringify({ MODEL, PROMPT_VERSION, Q })).digest('hex').slice(0, 16);
/** fixed-0.50 decision from P(yes): entry take iff p > 0.50 (the 'would take at 0.50' info column) ; exit sell iff p > 0.50 (exactly 0.50 -> skip / hold) */
const decide = (kind, p) => (kind === 'entry' ? (p > BUY_IF_P_ABOVE ? 'take' : 'skip') : p > SELL_IF_P_ABOVE ? 'sell' : 'hold');
/** the m3_exit decision at this point (fallback): entry take; exit hold while < 3 REAL minutes since the buy fill (m3_exit still holds), sell from 3 */
const fallbackFor = (kind, minutes) => (kind === 'entry' ? 'take' : minutes != null && Number.isFinite(+minutes) && +minutes < M3_EXIT_MIN ? 'hold' : 'sell');
/** normalise a configured entry rule ({type:'rank', pct, window, warmupAbove} | {type:'fixed', above}); anything else -> fixed 0.50 */
function normRule(r) { if (r && r.type === 'rank') { const pct = +r.pct, w = Math.round(+r.window), wu = +r.warmupAbove;
    if (pct > 0 && pct < 1 && w >= 1 && wu >= 0 && wu < 1) return { type: 'rank', pct, window: w, warmupAbove: wu }; }
  if (r && r.type === 'fixed' && +r.above >= 0 && +r.above < 1) return { type: 'fixed', above: +r.above }; return { ...ENTRY_RULE_DEFAULT }; }
/** cutoff from the rule and the previous answers (hist: P(yes) of earlier ok entry answers, newest first; answers only, never outcomes).
 *  rank: fewer than `window` answers -> take iff P > warmupAbove; else take iff P >= the pct quantile (nearest rank: sorted ascending, index ceil(pct*n)-1)
 *  of the last `window` answers. fixed: take iff P > above. -> {cut, strict (true: P > cut, false: P >= cut), label} */
function cutoffFor(rule, hist = []) { const r = normRule(rule);
  if (r.type === 'fixed') return { cut: r.above, strict: true, label: `fixed>${r.above}` };
  const h = hist.slice(0, r.window).filter((v) => Number.isFinite(v)); if (h.length < r.window) return { cut: r.warmupAbove, strict: true, label: `warmup>${r.warmupAbove} (${h.length}/${r.window})` };
  const s = [...h].sort((a, b) => a - b), q = s[Math.max(0, Math.ceil(r.pct * s.length) - 1)]; return { cut: q, strict: false, label: `p${Math.round(r.pct * 100)}of${r.window}` }; }
const takeBy = (p, c) => (c.strict ? p > c.cut : p >= c.cut);
/** info only (23 Oct 2026, Dobby queue): the history query threw, so cutoffFor saw no history and fell back to the warm-up cutoff. Same cut and
 *  strictness (the decision is unchanged); only the logged rule label gets HIST_FAIL_TAG so the report can count these entries. */
const HIST_FAIL_TAG = ' [history-query-failed]';
const histFailTag = (c) => (c ? { ...c, label: `${c.label}${HIST_FAIL_TAG}` } : c);
/** info: mid-rank percentile of p among the previous answers (0-1) */
const pctRank = (p, hist) => { const h = hist.filter((v) => Number.isFinite(v)); if (!h.length) return null; return +((h.filter((v) => v < p).length + 0.5 * h.filter((v) => v === p).length) / h.length).toFixed(4); };
const top10 = J.top10, rnd = (v, d = 4) => (v == null || !Number.isFinite(+v) ? null : +(+v).toPrecision(d)), bool = (v) => (v == null ? null : !!v);
/** entry snapshot: only data known when the question is asked. Shares are 0-1; top-10 placeholders 0.793 / 1.000 -> null */
function entryState(c) { return { lane: c.lane ?? null, signal: c.signal ?? null, signal_age_s: rnd(c.signalAgeS, 3), token_age_min: rnd(c.ageMin, 3),
  price_sol: rnd(c.priceSol), mcap_usd: rnd(c.mcapUsd), liquidity_sol: rnd(c.liqSol), liquidity_usd: rnd(c.liqUsd),
  last5min: { buys: c.last5?.buys ?? null, sells: c.last5?.sells ?? null, unique_buyers: c.last5?.uniq ?? null, per_minute_close_vs_now: c.last5?.closeRatios?.length ? c.last5.closeRatios : null },
  top10_holder_share: top10(c.top10), top1_holder_share: rnd(c.top1, 3), dev_sold_pct: rnd(c.devSoldPct, 3),
  has_description: bool(c.desc), has_x: bool(c.hasX), has_website: bool(c.website) }; }
/** exit snapshot at a checkpoint: the entry facts + how the position and the coin moved since */
function exitState(c) { return { ...entryState(c.entry || {}), minutes_held: rnd(c.minutes, 3), minutes_until_forced_sell: rnd(c.minutesLeft, 3),
  price_vs_entry: rnd(c.x), peak_vs_entry: rnd(c.peak), low_vs_entry: rnd(c.low), price_vs_1min_ago: rnd(c.x1),
  last3min: { buys: c.last3?.buys ?? null, sells: c.last3?.sells ?? null, unique_buyers: c.last3?.uniq ?? null, per_minute_close_vs_now: c.last3?.closeRatios?.length ? c.last3.closeRatios : null },
  liquidity_sol_now: rnd(c.liqSolNow), liquidity_now_vs_entry: rnd(c.liqVsEntry) }; }
/** completeness of a state: share of non-null leaf fields (an array is one leaf) -> {score, n, nulls: [paths]} */
function completeness(st) { const nulls = []; let n = 0;
  const walk = (o, pre) => { for (const [k, v] of Object.entries(o || {})) { const p = pre ? `${pre}.${k}` : k;
    if (v && typeof v === 'object' && !Array.isArray(v)) walk(v, p); else { n++; if (v == null) nulls.push(p); } } };
  walk(st, ''); return { score: n ? +((n - nulls.length) / n).toFixed(3) : null, n, nulls }; }
/** validate a /v1/systemone noul reply -> {ok, p, inTok, outTok, model} | {ok:false, why} */
function validate(j, kind) {
  if (!ACTIONS[kind]) return { ok: false, why: 'bad kind' };
  if (!j || typeof j !== 'object' || !j.answers || typeof j.answers !== 'object') return { ok: false, why: 'no answers' };
  const a = j.answers.d; if (!a || a.type !== 'noul') return { ok: false, why: 'answer d missing or not a noul' };
  if (!(typeof a.noul === 'number' && Number.isFinite(a.noul) && a.noul >= 0 && a.noul <= 1)) return { ok: false, why: 'noul not a probability in 0-1' };
  const u = j.usage; if (!u || !Number.isInteger(u.input_tokens) || u.input_tokens < 0) return { ok: false, why: 'usage invalid' };
  if (typeof j.model !== 'string' || !j.model) return { ok: false, why: 'model missing' };
  return { ok: true, p: a.noul, inTok: u.input_tokens, outTok: u.output_tokens ?? 0, model: j.model }; }
const bodyFor = (kind, state) => ({ model: MODEL, state, questions: { d: Q[kind] } });
const estCost = (body) => Math.ceil(JSON.stringify(body).length / 2) * PRICE_PER_INPUT_TOKEN + 400 * PRICE_PER_INPUT_TOKEN;
const dubaiDay = J.dubaiDay;
function readKey() { if (process.env.JEV_API_KEY) return process.env.JEV_API_KEY;
  try { const m = fs.readFileSync(process.env.JEV_ENV_FILE || '.env.local', 'utf8').match(/^JEV_API_KEY=(\S+)$/m); return m ? m[1] : null; } catch { return null; } }
// jev_calls is shared with jev_m3 (same table = one $5 cap). New nullable columns only (guarded ADD COLUMN; old rows untouched).
const ADD_COLS = [['x_now_ms', 'INTEGER'], ['x_next', 'REAL'], ['x_next_ms', 'INTEGER'], ['state_json', 'TEXT'],
  ['variant', 'TEXT'], ['p_yes', 'REAL'], ['completeness', 'REAL'], ['null_fields', 'TEXT'], ['wait_ms', 'INTEGER'], ['ref_px', 'REAL'],
  ['x5', 'REAL'], ['x5_ms', 'INTEGER'], ['x15', 'REAL'], ['x15_ms', 'INTEGER'], ['x60', 'REAL'], ['x60_ms', 'INTEGER'],
  ['win_end_ms', 'INTEGER'], ['x_end', 'REAL'], ['x_end_ms', 'INTEGER'], ['x_best', 'REAL'], ['x_worst', 'REAL'], ['win_partial', 'INTEGER'],
  ['cutoff', 'REAL'], ['cutoff_rule', 'TEXT'], ['take_at_050', 'INTEGER'], ['p_pctile', 'REAL'], ['holder_src', 'TEXT'], ['min_since_fill', 'REAL']];
/** create({db, fetchImpl, key, now, capUsd, timeoutMs, entryRule}) -> {ask(kind, meta, state) -> Promise<decision>, markHorizon, markWindow, spentToday, hasKey}; never throws */
function create(o = {}) {
  const db = o.db, f = o.fetchImpl || globalThis.fetch, now = o.now || Date.now, cap = o.capUsd ?? CAP_USD, tmo = o.timeoutMs ?? TIMEOUT_MS;
  const key = o.key !== undefined ? o.key : readKey(), rule = normRule(o.entryRule);
  const variant = typeof o.variant === 'string' && o.variant ? o.variant : VARIANT; // 24 Oct 2026 capture fix #1: 'jev_p3_shadow' hot standby (same model / prompt / rule)
  db.exec(J.SCHEMA); try { db.exec('CREATE INDEX IF NOT EXISTS ix_jev_day ON jev_calls(day)'); } catch {}
  { const have = new Set(db.prepare('PRAGMA table_info(jev_calls)').all().map((c) => c.name)); for (const [c, t] of ADD_COLS) if (!have.has(c)) db.exec(`ALTER TABLE jev_calls ADD COLUMN ${c} ${t}`); }
  const ins = db.prepare('INSERT INTO jev_calls (ts_ms, day, pos_id, token, lane, kind, checkpoint_min, model_req, model_resp, prompt_version, prompt_hash, state_hash, latency_ms, input_tokens, output_tokens, cost_usd, ' +
    'status, action, confidence, probs, reason, fallback, err, x_now, x_now_ms, candle_ms, state_json, variant, p_yes, completeness, null_fields, wait_ms, ref_px, win_end_ms, ' +
    'cutoff, cutoff_rule, take_at_050, p_pctile, holder_src, min_since_fill) VALUES (' + Array(40).fill('?').join(',') + ')');
  // previous ok jev_p3 entry answers of this prompt (answers only, never outcomes), newest first
  // standby: the rank window continues over jev_p3's own answers + the standby's (answers only); jev_p3 itself is unchanged (its own answers only)
  const histQ = variant === VARIANT ? db.prepare("SELECT p_yes FROM jev_calls WHERE variant='jev_p3' AND kind='entry' AND status='ok' AND p_yes IS NOT NULL AND prompt_hash=? ORDER BY id DESC LIMIT ?")
    : db.prepare("SELECT p_yes FROM jev_calls WHERE variant IN ('jev_p3', ?) AND kind='entry' AND status='ok' AND p_yes IS NOT NULL AND prompt_hash=? ORDER BY id DESC LIMIT ?");
  const histAll = (h, n) => (variant === VARIANT ? histQ.all(h, n) : histQ.all(variant, h, n));
  const spent = db.prepare('SELECT COALESCE(SUM(cost_usd),0) s FROM jev_calls WHERE day=?'); // ALL variants: the cap is shared with jev_m3
  const upH = Object.fromEntries(HORIZONS_MIN.map((h) => [h, db.prepare(`UPDATE jev_calls SET x${h}=?, x${h}_ms=? WHERE id=?`)]));
  const upW = db.prepare('UPDATE jev_calls SET x_end=?, x_end_ms=?, x_best=?, x_worst=?, win_partial=? WHERE id=?');
  const spentToday = () => spent.get(dubaiDay(now())).s;
  const markHorizon = (id, h, x, ms) => { try { upH[h]?.run(x ?? null, ms ?? null, id); } catch {} };
  const markWindow = (id, xEnd, xEndMs, best, worst, partial) => { try { upW.run(xEnd ?? null, xEndMs ?? null, best ?? null, worst ?? null, partial ? 1 : 0, id); } catch {} };
  async function ask(kind, meta, state) {
    const t0 = now(), body = bodyFor(kind, state), sj = JSON.stringify(state), sh = crypto.createHash('sha256').update(sj).digest('hex').slice(0, 16), cm = completeness(state);
    const rec = (status, v, extra = {}) => { const fb = !v || !v.ok, cost = v?.inTok != null ? v.inTok * PRICE_PER_INPUT_TOKEN : (extra.cost ?? 0), tR = now();
      let mins = null; try { mins = typeof meta.minutesNow === 'function' ? meta.minutesNow() : meta.minutes ?? null; } catch {} if (!Number.isFinite(mins)) mins = kind === 'exit' ? meta.checkpoint ?? null : null;
      let cut = null, hist = [], histErr = false; if (kind === 'entry' && !fb) { try { hist = histAll(PROMPT_HASH, rule.type === 'rank' ? rule.window : 1).map((r) => r.p_yes); } catch { histErr = true; } cut = cutoffFor(rule, hist);
        if (histErr) cut = histFailTag(cut); } // 23 Oct 2026 (info only): history query failed -> same cutoff as before (warm-up value), label tagged
      const action = fb ? fallbackFor(kind, mins) : kind === 'entry' ? (takeBy(v.p, cut) ? 'take' : 'skip') : decide(kind, v.p);
      const d = { kind, variant, action, fallback: fb, status, pYes: fb ? null : v.p, latencyMs: extra.lat ?? null, costUsd: cost, model: v?.model || null, err: extra.err || null, completeness: cm.score, nulls: cm.nulls,
        cutoff: cut?.cut ?? null, cutoffRule: cut?.label ?? null, takeAt050: kind === 'entry' && !fb ? v.p > BUY_IF_P_ABOVE : null, pPctile: kind === 'entry' && !fb ? pctRank(v.p, hist) : null, minutes: mins };
      let xNow = null, ref = null; try { xNow = typeof meta.xNow === 'function' ? meta.xNow() : meta.x ?? null; } catch {} try { ref = typeof meta.refPx === 'function' ? meta.refPx() : meta.refPx ?? null; } catch {}
      d.xNow = Number.isFinite(xNow) ? xNow : null; d.refPx = Number.isFinite(ref) && ref > 0 ? ref : null; d.t = tR;
      try { const r = ins.run(t0, dubaiDay(t0), meta.posId ?? null, meta.token ?? null, meta.lane ?? null, kind, meta.checkpoint ?? null, MODEL, d.model, PROMPT_VERSION, PROMPT_HASH, sh, d.latencyMs, v?.inTok ?? null, v?.outTok ?? null, cost,
        status, d.action, null, fb ? null : JSON.stringify({ yes: v.p }), fb ? null : `P(yes) ${v.p} ${kind === 'entry' ? `buy if ${cut.strict ? '>' : '>='} ${+cut.cut.toFixed(4)} (${cut.label})` : 'sell if > 0.50'}`, fb ? 1 : 0, d.err, d.xNow, d.xNow != null ? tR : null, meta.candleMs ?? null,
        sj ?? null, variant, d.pYes, cm.score, JSON.stringify(cm.nulls), meta.waitMs ?? null, d.refPx, meta.winEndMs ?? null,
        d.cutoff, d.cutoffRule, d.takeAt050 == null ? null : d.takeAt050 ? 1 : 0, d.pPctile, meta.holderSrc ?? null, kind === 'exit' && Number.isFinite(mins) ? +(+mins).toFixed(3) : null); d.callId = Number(r.lastInsertRowid); } catch (e) { d.logErr = e.message; }
      return d; };
    if (!ACTIONS[kind]) return rec('bad-kind', null);
    if (!key) return rec('no-key', null);
    const est = estCost(body); if (spentToday() + est > cap) return rec('cap', null, { err: `today ${spentToday().toFixed(4)} + est ${est.toFixed(6)} > cap ${cap} (shared with jev_m3)` });
    const ac = new AbortController(), timer = setTimeout(() => ac.abort(), tmo);
    try { const r = await f(ENDPOINT, { method: 'POST', headers: { Authorization: 'Bearer ' + key, 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal: ac.signal });
      const lat = now() - t0, txt = await r.text(); clearTimeout(timer);
      if (lat > tmo) return rec('timeout', null, { lat, err: `answer after ${lat} ms`, cost: est });
      if (!r.ok) return rec('http-' + r.status, null, { lat, err: txt.slice(0, 160).replace(/Bearer\s+\S+/g, 'Bearer ***') });
      let j = null; try { j = JSON.parse(txt); } catch { return rec('invalid', null, { lat, err: 'not JSON' }); }
      const v = validate(j, kind); if (!v.ok) { const c = Number.isInteger(j?.usage?.input_tokens) ? j.usage.input_tokens * PRICE_PER_INPUT_TOKEN : est; return rec('invalid', null, { lat, err: v.why, cost: c }); }
      return rec('ok', v, { lat });
    } catch (e) { clearTimeout(timer); const lat = now() - t0; return rec(e.name === 'AbortError' ? 'timeout' : 'error', null, { lat, err: String(e.message || e).slice(0, 160), cost: e.name === 'AbortError' ? est : 0 }); }
  }
  return { ask, markHorizon, markWindow, spentToday, hasKey: !!key, rule, variant };
}
module.exports = { create, validate, decide, fallbackFor, normRule, cutoffFor, takeBy, histFailTag, HIST_FAIL_TAG, pctRank, ENTRY_RULE_DEFAULT, ENTRY_RULE_P3, entryState, exitState, completeness, bodyFor, estCost, ENDPOINT, MODEL, PROMPT_VERSION, PROMPT_HASH, VARIANT, Q, ACTIONS,
  CAP_USD, TIMEOUT_MS, DATA_WAIT_MS, PRICE_PER_INPUT_TOKEN, CHECKPOINTS_MIN, CAP_MIN, M3_EXIT_MIN, BUY_IF_P_ABOVE, SELL_IF_P_ABOVE, HIT_X, HORIZONS_MIN, ADD_COLS, dubaiDay };
