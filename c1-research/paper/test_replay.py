"""End-to-end test of bot.py's DB/ledger code paths on historical r2 data (temp DB, no network)."""
import os, sys, json
os.environ['C1_DB'] = '/tmp/c1_test.db'; os.environ['C1_LOGDIR'] = '/tmp/c1_test_logs'
for f in ['/tmp/c1_test.db', '/tmp/c1_test.db-wal', '/tmp/c1_test.db-shm']:
    if os.path.exists(f): os.remove(f)
import pandas as pd, numpy as np
import bot, core
from core import FIVE_MIN
bot.setup_logging()
df = pd.read_pickle('../r2/cache_ETHUSDT.pkl')
df = df[df.index >= sys.argv[1] if len(sys.argv) > 1 else '2026-09-01']
fund = pd.Series(np.diff(np.r_[0, pd.read_pickle('../r2/cache_ETHUSDT.pkl').cumF.values]), index=pd.read_pickle('../r2/cache_ETHUSDT.pkl').index)
K = [(ts.value // 10**6, r.o, r.h, r.l, r.c, r.v, ts.value // 10**6 + FIVE_MIN - 1) for ts, r in df.iterrows()]
class Fake:
    name = 'fake-r2-cache'; WS = None
    def funding(self, T):
        x = fund.get(pd.Timestamp(T, unit='ms', tz='UTC'), 0.0); return (x, None) if x else None
    def next_funding_time(self): return None
b = bot.Bot(); b.feed = Fake()
b.engine = core.Engine({n: core.Book(n, eq, k) for n, eq, k in bot.BOOKS})
b.st.meta('started_at', K[1100][0]); b.st.meta('source', 'fake')
for k in K[:1100]: b.engine.bars.append(*k[:6])
b.last_t = K[1099][0]; b.save_state(None, None, None, [], 0)
for k in K[1100:]: b.process(k, book_snap=((k[4]-0.01, k[4]) if os.environ.get("SNAP") else None))
# restart simulation: reload state from DB into a fresh Bot and continue would be identical; check state round-trip
lt, st = b.st.load(); e2 = core.Engine({}); e2.load_state(st); print('state round-trip ok, last', bot.iso(lt), 'books', list(e2.books))
