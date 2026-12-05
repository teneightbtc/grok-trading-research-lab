# C1 ETH volume-spike momentum: paper-trading bot

**Paper only.** No exchange account, no API keys, no orders sent anywhere. Uses public market data only.
Built 2 Nov 2026 to test live the rule "C1" from `$PROJECT_ROOT/r2` (Page "$100 a day from $1,000", section
"Round 2: aggressive edge hunt", paper-trade spec).

## Running it
```
./ctl.sh status            # supervisor + bot pids, heartbeat age
./ctl.sh start|stop|restart
./ctl.sh ensure            # idempotent: starts it only if it is not running (use from a scheduler)
./venv/bin/python report.py [--trades N] [--signals N]     # status report (read-only)
```
Process layout: `ctl.sh` starts `supervisor.sh` with `setsid nohup`. The supervisor restarts `bot.py` if it exits
(5s backoff, doubling up to 5 min) and kills/restarts it if `heartbeat.json` is older than 180s. The box has no
systemd user session and no cron, so **after a box reboot something has to run `ctl.sh ensure`** (e.g. a scheduled
Grok Bot routine every 15-60 min). On restart the bot restores its full state from SQLite and replays every 5m bar
it missed (from Binance REST), so open positions, pending orders and halts carry on correctly.

## Files
| file | what |
|---|---|
| `core.py` | pure strategy/simulation logic (signal, baseline, ATR, exits, fills, accounts, rules) |
| `bot.py` | live runner: data feeds, SQLite ledger, restart/replay, heartbeat |
| `report.py` | status CLI |
| `validate.py` | replays r2's cached history through `core.py` and compares trade by trade with r2's own C1 trades |
| `test_replay.py` | end-to-end test of the bot/ledger code on history (temp DB in /tmp) |
| `c1_paper.db` | SQLite ledger (WAL) |
| `logs/bot.log` (rotating), `logs/supervisor.log`, `logs/stdout.log` | logs |
| `heartbeat.json`, `bot.pid`, `supervisor.pid` | liveness |

## Data
* Binance USD-M public: REST `fapi/v1/klines` (warm-up, gap fill, restart replay), websocket
  `wss://fstream.binance.com/market/ws/ethusdt@kline_5m` (closed-bar trigger; the legacy `/ws/` path times out from
  this box), `.../public/ws/ethusdt@bookTicker` (best bid/ask, for post-only rejection), `fapi/v1/fundingRate`
  (actual funding paid/received, with mark price). If the websocket stalls, REST catch-up kicks in 20s after a bar close.
* Fallback (only if Binance is unreachable at start-up): Bybit v5 public REST (polling).
* Second fallback (added 5 Nov 2026, when the box became geo-blocked by Binance fapi HTTP 451 and Bybit HTTP 403):
  **OKX** public REST, `ETH-USDT-SWAP` (`/api/v5/market/history-candles` bar=5m, paginated backwards with `after`;
  only `confirm=1` bars; newest-first re-sorted), `/api/v5/public/funding-rate-history` (`realizedRate`; no mark in
  OKX history, so the bar open is used as mark), `/api/v5/public/funding-rate` (next funding time),
  `/api/v5/market/ticker` (best bid/ask for the post-only check, polled right after each close). REST polling: a bar is
  processed ~3-8s after its close. Volume = `volCcy` (ETH, same unit as Binance kline volume), so qv = v x close in USDT.
* Feed order at every start: Binance, Bybit, OKX (`C1_SOURCE=<name>` forces one first). The rolling history (24h
  baseline, ATR) is always rebuilt from the active feed only, so exchanges are never mixed inside one run. On a fallback
  feed the bot probes Binance every 30 min and, after 2 consecutive successes, exits cleanly so the supervisor restarts
  it on Binance. Nov 2-4 check: OKX reproduces exactly the same 6 signal bars as Binance (relv15 corr 0.98; OKX 5m
  quote volume ~0.78x Binance, which cancels in the ratio). Fees/costs unchanged (Binance-style 0.02%/0.05%).

## Rule as implemented (C1)
Every closed 5m bar (all times UTC):
* **15m volume** = sum of (volume x close) of the last three 5m bars. **Normal** = median of 5m (volume x close)
  over the previous 288 bars (24h, excluding the current bar) x 3. (r2 `sig.volspike(k=12, thr=0.008, mode='mom', agg=3)`)
* **Signal** if 15m volume > 12x normal and |close / open three bars ago - 1| > 0.8%. Direction = direction of the move.
* **Entry (maker books):** post-only limit at the signal bar's close, valid for the next 5m bar only.
  Filled only if price trades strictly *through* the limit (low < limit for a buy, high > limit for a sell).
  Rejected as post-only (= missed) if, when posted, best ask <= limit (buy) / best bid >= limit (sell).
  Missed orders are skipped and logged. **Taker book:** market entry at the next bar's open + 0.02% slippage.
* **Stop** 2% from entry. **Half off at +1R** (+2%, maker) and stop to break-even (+0.1%) once the best price reaches +1R.
  **Trailing stop**: best price - 3 x ATR, where ATR = mean over the previous 288 bars of the rolling 1h (12-bar)
  high-low range (r2 `atrh`). **Rest closed at +2R** (+4%, maker) **or after 24h** (288 bars, taker).
  Stops/trail/time exits are taker + 0.02% slippage. Stop-first if a stop and a target are in the same bar; gaps through
  the stop fill at the open. Exits are evaluated on closed 5m bars exactly as the backtest did.
* **Costs:** maker 0.02%, taker 0.05%, slippage 0.02% per taker fill, actual Binance funding at each funding time on the
  remaining position (long pays positive funding).
* **Size:** risk 2% of equity per trade = 1x notional with the 2% stop; leverage cap 3x; one position at a time.
* **Daily (UTC day = 04:00 Dubai):** no new trades for the rest of the day after realised +$100 or -3% of day-start equity.
* **Kill switches:** size halved when equity <= 90% of peak; trading stops when equity <= 80% of peak (manual review).
* **Accounts:** `maker_1000` (primary, $1,000), `maker_2000` (shadow, $2,000), `taker_1000` (same rules, taker entries).
  Plus unit "virtual" ledgers for every acted-on signal: the maker outcome ignoring post-only rejection and the taker
  outcome, used for the "were the missed trades the best ones?" check.

### Differences from the summary / r2 code (deliberate)
* Spec values used where the summary differed: daily stop **-3%** (not -5%), halve size at **-10%** (not -15%),
  stop at **-20%** (not -25%), leverage cap **3x** (not 5x). Risk 2% => effective leverage ~1x (0.5x after halving).
* r2's backtest computed the signal on **Binance spot** ETHUSDT klines (`data-api.binance.vision/api/v3`), with perp funding.
  This bot uses **USD-M perpetual** klines as instructed. Sep-Oct 2026 check: 58 of 62 spot signal bars also fire on perp
  data; perp fires 13 extra (33 vs 30 distinct spikes).
* Maker fill: r2 filled on a touch (low <= limit); here price must trade through, and post-only rejection is modelled
  from the live order book. Queue position is not modelled (so trade-through fills are still optimistic).
* Fees are charged on actual exit notional (r2 used entry notional); maker stop distance is measured from the actual limit
  fill. `validate.py` on Nov 2025-Nov 2026: taker 159/159 trades identical (median diff 0.06bp); maker (touch rule)
  159/159 same trades, mean 6.3bp vs r2 6.7bp.
* Daily-rule day is the UTC day (as in r2), not the Dubai day.

## Ledger (SQLite `c1_paper.db`)
`bars` (every processed 5m bar with baseline, 15m volume ratio, 15m move, ATR; `replayed`=1 if processed after a restart),
`signals` (every qualifying bar incl. skipped ones, UTC and Dubai times, action), `orders` (per book: placed / filled /
missed + reason, limit, fill, book bid/ask, or skip reason), `trades` (entry/exit, reason, legs, fees, funding, net, bp),
`funding`, `equity` (every 5m, realised + mark-to-market), `daily`, `events`, `state` (JSON snapshot for restart), `meta`.

## Pass/fail (spec)
After 100 acted-on signals (limit orders placed by the primary book) or 6 months, whichever first: pass only if fill
rate >= 60%, average net >= +5bp per filled trade after fees and funding, and missed trades were not the best ones
(compared on the same-signal taker outcome). `report.py` tracks this. Backtest pace: ~140-160 trades a year
(about 3 a week, clustered), so 6 months will probably come first.
