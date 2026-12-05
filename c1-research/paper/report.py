#!/usr/bin/env python3
"""Status report for the C1 paper bot. Usage: report.py [--trades N] [--signals N]   (read-only)"""
import os, sys, json, time, sqlite3, argparse, datetime as dt, math
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from core import P
DUBAI = dt.timezone(dt.timedelta(hours=4))
ap = argparse.ArgumentParser(); ap.add_argument('--trades', type=int, default=15); ap.add_argument('--signals', type=int, default=15)
a = ap.parse_args()
c = sqlite3.connect(f"file:{os.environ.get('C1_DB', HERE + '/c1_paper.db')}?mode=ro", uri=True)
q = lambda s, *p: c.execute(s, p).fetchall()
one = lambda s, *p: (c.execute(s, p).fetchone() or [None])[0]
def dxb(t_ms): return dt.datetime.fromtimestamp(t_ms / 1000, DUBAI).strftime('%d %b %H:%M') if t_ms else '-'
def alive(pidf):
    try:
        pid = int(open(os.path.join(HERE, pidf)).read()); os.kill(pid, 0); return pid
    except Exception: return None
meta = dict(q('SELECT key,value FROM meta'))
print('=' * 78); print('C1 ETH volume-spike momentum - PAPER TRADING (no real money)'.center(78)); print('=' * 78)
now = time.time()
print(f"Report time: {dt.datetime.now(DUBAI):%a %d %b %Y %H:%M} Dubai (UTC+4)")
started = int(meta.get('started_at', 0))
print(f"Running since: {dxb(started)} Dubai  ({(now*1000-started)/86400000:.1f} days)   data source: {meta.get('source')}")
# ---- process / feed health
hb = {}
try: hb = json.load(open(os.path.join(HERE, 'heartbeat.json')))
except Exception: pass
sp, bp = alive('supervisor.pid'), alive('bot.pid')
hb_age = now - hb.get('ts', 0)
wsa = now - (hb.get('ws_last_msg') or 0)
print(f"Process: supervisor {'pid '+str(sp) if sp else 'DOWN'} | bot {'pid '+str(bp) if bp else 'DOWN'} | heartbeat {hb_age:.0f}s ago | "
      f"websocket {'live' if hb.get('ws_connected') and wsa < 60 else 'NOT live'} (last msg {wsa:.0f}s ago, connects {hb.get('ws_connects')})")
lb = q('SELECT t,c,base_med_qv,relv15,ret15,atrh,replayed FROM bars ORDER BY t DESC LIMIT 1')
nb = one('SELECT COUNT(*) FROM bars')
if lb:
    t, cl, base, relv, r, atr, rp = lb[0]
    lag = (now * 1000 - (t + 300000)) / 1000
    print(f"Last closed 5m bar: {dxb(t)} Dubai (closed {lag:.0f}s ago) close {cl:.2f} | live price {hb.get('last_px')}")
    print(f"Baseline: median 5m volume (v x close) over prior 24h = ${base/1e6:.2f}M -> 15m 'normal' = ${3*base/1e6:.2f}M")
    print(f"Last 15m: volume {relv:.2f}x normal (need >{P['K']:.0f}x), move {r*100:+.3f}% (need >{P['THR']*100:.1f}%), ATR(1h range avg) {atr:.2f}")
    mx = q("SELECT MAX(relv15), MAX(ABS(ret15)) FROM bars WHERE t >= ?", t - 86400000)[0]
    print(f"Max in last 24h of logged bars: volume {mx[0] or 0:.2f}x, |move| {(mx[1] or 0)*100:.2f}%   (bars logged: {nb})")
else:
    print('No bars processed yet (first bar is logged ~5 min after start).')
# ---- books
st = json.loads(one('SELECT json FROM state WHERE id=1') or '{}')
price = hb.get('last_px') or (lb[0][1] if lb else None)
print('-' * 78); print('Accounts (day = UTC day, resets 04:00 Dubai)')
for name, b in st.get('books', {}).items():
    eq = b['equity']; pos = b.get('pos'); tr = b.get('trade')
    mtm = eq + (pos['d'] * (price - pos['e']) * tr['qty'] * pos['rem'] if pos and price else 0)
    dd = (eq / b['peak'] - 1) * 100
    flags = 'KILLED (-20% from peak)' if b['killed'] else (f"halted today: {b['day_halt']}" if b['day_halt'] else 'active')
    mult = 0.5 if eq <= (1 - P['DD_HALVE']) * b['peak'] else 1.0
    print(f"{name:11s} start ${b['eq0']:,.0f} | equity ${eq:,.2f} (mark-to-market ${mtm:,.2f}) | {100*(mtm/b['eq0']-1):+.2f}% | peak ${b['peak']:,.2f} dd {dd:.1f}% | "
          f"today {eq-b['day_start']:+.2f} | size x{mult} | {flags}")
    if pos:
        up = pos['d'] * (price - pos['e']) * tr['qty'] * pos['rem'] if price else float('nan')
        print(f"    OPEN {'LONG' if pos['d']>0 else 'SHORT'} {tr['qty']*pos['rem']:.4f} ETH @ {pos['e']:.2f} since {dxb(pos['entry_t'])} Dubai | stop {pos['stop']:.2f} ({pos['stop_kind']}) "
              f"| 1R {pos['p1']:.2f}{' (taken)' if pos['took'] else ''} | 2R {pos['tp']:.2f} | bars {pos['bars']}/288 | unrealised {up:+.2f} | fees {tr['fees']:.2f} funding {tr['funding']:+.4f}")
    if b.get('pending'):
        pdg = b['pending']; print(f"    PENDING {'BUY' if pdg['d']>0 else 'SELL'} limit {pdg['limit']:.2f} for bar {dxb(pdg['bar_t'])} Dubai, notional ${pdg['notional']:.2f}")
# ---- trades
print('-' * 78); print(f'Trades (last {a.trades}, all paper accounts)')
rows = q('SELECT book,signal_id,dir,entry_dubai,entry_px,exit_dubai,exit_px,exit_reason,notional,fees,funding,net,net_bp FROM trades WHERE virtual=0 ORDER BY id DESC LIMIT ?', a.trades)
if not rows: print('  none yet')
for r in rows:
    print(f"  {r[0]:11s} sig#{r[1]} {'L' if r[2]>0 else 'S'} in {r[3]} @{r[4]:.2f} out {r[5]} @{r[6]:.2f} {r[7]:12s} ${r[8]:.0f} fees {r[9]:.2f} fund {r[10]:+.3f} net {r[11]:+.2f} ({r[12]:+.1f}bp)")
# ---- signals
print('-' * 78)
ns = one('SELECT COUNT(*) FROM signals'); ncl = one('SELECT COUNT(*) FROM signals WHERE new_cluster=1')
print(f'Signals seen: {ns} qualifying 5m bars ({ncl} distinct spikes). Last {a.signals} (times = order bar start, Dubai):')
for r in q('SELECT id,bar_t,dir,ret15,relv15,close,action_primary,replayed FROM signals ORDER BY id DESC LIMIT ?', a.signals):
    o = q('SELECT status,fill_px FROM orders WHERE signal_id=? AND book="maker_1000"', r[0])
    print(f"  #{r[0]} {dxb(r[1]+300000)} {'LONG ' if r[2]>0 else 'SHORT'} move {r[3]*100:+.2f}% vol {r[4]:.1f}x close {r[5]:.2f} -> {r[6]} {('['+o[0][0]+']') if o else ''}{' (replayed after restart)' if r[7] else ''}")
if not ns: print('  none yet')
# ---- pass/fail
print('-' * 78); print('Pass/fail test (spec: after 100 signals or 6 months)')
placed = q("SELECT o.signal_id,o.status FROM orders o WHERE o.book='maker_1000' AND o.virtual=0 AND (o.status IN ('filled','missed','pending'))")
nres = [x for x in placed if x[1] != 'pending']; nfill = sum(1 for x in nres if x[1] == 'filled')
days = (now * 1000 - started) / 86400000
mk = q("SELECT net_bp FROM trades WHERE book='maker_1000' AND virtual=0")
fr = nfill / len(nres) if nres else float('nan')
avg = sum(x[0] for x in mk) / len(mk) if mk else float('nan')
vt = dict(q("SELECT signal_id, net_bp FROM trades WHERE virtual=1 AND book='virtual_taker'"))
filled_ids = [x[0] for x in nres if x[1] == 'filled']; missed_ids = [x[0] for x in nres if x[1] == 'missed']
fv = [vt[i] for i in filled_ids if i in vt]; mv = [vt[i] for i in missed_ids if i in vt]
mean = lambda x: sum(x) / len(x) if x else float('nan')
fmt = lambda v: 'n/a' if v != v else f'{v:+.1f}'
print(f"  Progress: {len(placed)}/100 signals acted on (limit orders placed, primary $1,000 book) | {days:.1f}/182 days")
print(f"  Fill rate: {nfill}/{len(nres)} = {fr*100:.0f}%  (pass needs >= 60%)" if nres else "  Fill rate: n/a (no orders yet)  (pass needs >= 60%)")
rj = one("SELECT COUNT(*) FROM orders WHERE book='maker_1000' AND note='post_only_reject'")
vm = q("SELECT status FROM orders WHERE book='virtual_maker' AND status IN ('filled','missed')")
vfr = sum(1 for x in vm if x[0] == 'filled') / len(vm) if vm else float('nan')
print(f"    of the misses, {rj} were post-only rejections (best bid/ask already at/through the limit when posted); "
      f"fill rate on trade-through alone: {'n/a' if vfr != vfr else f'{vfr*100:.0f}%'} (n={len(vm)})")
print(f"  Avg net per filled maker trade: {fmt(avg)}bp over {len(mk)} closed trades  (pass needs >= +5bp)")
print(f"  Missed-vs-filled check (same-signal taker shadow, net bp): filled {fmt(mean(fv))} (n={len(fv)}) vs missed {fmt(mean(mv))} (n={len(mv)})  (pass needs missed not the best)")
tk = q("SELECT net_bp FROM trades WHERE book='taker_1000' AND virtual=0")
print(f"  Taker-entry comparison book: {len(tk)} trades, avg {fmt(mean([x[0] for x in tk]))}bp")
done = len(placed) >= 100 or days >= 182
if done:
    ok = nres and fr >= 0.6 and avg >= 5 and not (mv and fv and mean(mv) > mean(fv))
    print(f"  VERDICT: {'PASS' if ok else 'FAIL'}")
else:
    print('  VERDICT: pending (test not complete)')
print(f"  Expected pace (backtest, Nov 2022-Nov 2026): ~150-160 trades/yr (~3/week, but clustered: 0 in some weeks, several in a volatile day).")
print(f"  ~100 orders takes ~7-8 months at that pace, so the 6-month limit will probably come first.")
k = q("SELECT ts,kind,msg FROM events WHERE kind IN ('restart','kill_switch') ORDER BY id DESC LIMIT 3")
if k: print('-' * 78); [print(f"  event {x[0]} UTC {x[1]}: {x[2][:90]}") for x in k]
