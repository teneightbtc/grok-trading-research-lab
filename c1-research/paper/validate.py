"""Offline check: replay r2's cached ETHUSDT 5m history through core.Engine and compare trade-by-trade with
r2's C1 trades (taker entry, and maker_entry=True). Uses r2 files READ-ONLY (numba cache -> /tmp)."""
import os, sys
os.environ['NUMBA_CACHE_DIR'] = '/tmp/c1_numba'; sys.dont_write_bytecode = True
import numpy as np, pandas as pd
import core
from core import P, Engine, Book
sys.path.insert(0, '../r2')
import eng, sig

START, END = sys.argv[1] if len(sys.argv) > 1 else '2025-11-01', sys.argv[2] if len(sys.argv) > 2 else '2026-11-01'
df = pd.read_pickle('../r2/cache_ETHUSDT.pkl')

def r2_trades(maker_entry):   # copy of stage3.trades() for C1 (not imported: stage3 runs analyses at import)
    d0 = df; i, d = sig.volspike(d0, k=12, thr=0.008, mode='mom', tf=0, agg=3); sd = np.full(len(i), 0.02)
    ex = {'tpR': 2, 'trail_t': 2, 'trail_p': 3.0, 'beR': 1, 'pfrac': 0.5, 'p1R': 1.0, 'maxb': 288}
    if maker_entry:
        C = d0.c.values; L = d0.l.values; H = d0.h.values; nx = np.minimum(i + 1, len(d0) - 1)
        fill = np.where(d > 0, L[nx] <= C[i], H[nx] >= C[i]); i, d, sd = i[fill], d[fill], sd[fill]
        d0 = d0.copy(); O = d0.o.values.copy(); O[nx[fill]] = C[i]; d0['o'] = O
    tr = eng.run_trades(d0, i, d, sd, ex)
    if maker_entry: tr['cost'] = tr.cost - eng.TAKER + eng.MAKER; tr['ret'] = tr.ret + eng.SLIP; tr['net'] = tr.ret - tr.cost - tr.fund
    return tr[(tr.t_in >= START) & (tr.t_in < END)]

# disable account rules so per-trade results are comparable with r2's raw trade list
P.update(FILL_RULE=os.environ.get('FILL','touch'), DAY_TGT_USD=1e18, DAY_STOP=1e9, DD_STOP=2.0, DD_HALVE=2.0)
fund = pd.Series(np.diff(np.r_[0, df.cumF.values]), index=df.index)
sub = df[(df.index >= pd.Timestamp(START, tz='UTC') - pd.Timedelta(days=2)) & (df.index < END)]
e = Engine({'maker': Book('maker', 1000.0, 'maker'), 'taker': Book('taker', 1000.0, 'taker')})
closes = []; sid = 0; t0 = pd.Timestamp(START, tz='UTC').value // 10**6
for ts, r in sub.iterrows():
    t = ts.value // 10**6
    ff = (lambda T: (fund.loc[pd.Timestamp(T, unit='ms', tz='UTC')], r.c) if fund.loc[pd.Timestamp(T, unit='ms', tz='UTC')] != 0 else None)
    ind, evs, s = e.on_bar(t, r.o, r.h, r.l, r.c, r.v, funding_fn=ff, primary='maker', next_sig_id=sid)
    if s: sid += 1
    closes += [x for x in evs if x['type'] == 'close' and not x['virtual']]
mine = pd.DataFrame(closes)
mine['t_in'] = pd.to_datetime(mine.entry_t, unit='ms', utc=True)
mine = mine[mine.t_in >= START]
for book, me in [('taker', False), ('maker', True)]:
    a = mine[mine.book == book].set_index('t_in'); b = r2_trades(me).set_index('t_in')
    common = a.index.intersection(b.index)
    diff = (a.loc[common, 'net_bp'] - b.loc[common, 'net'] * 1e4)
    print(f'{book}: live-engine n={len(a)} mean={a.net_bp.mean():.2f}bp | r2 n={len(b)} mean={b.net.mean()*1e4:.2f}bp | '
          f'matched {len(common)} | |diff| median {diff.abs().median():.2f}bp max {diff.abs().max():.2f}bp | '
          f'only-live {len(a.index.difference(b.index))} only-r2 {len(b.index.difference(a.index))}')
    same_reason = None
