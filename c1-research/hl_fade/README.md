# HIP-3 weekend fade — forward paper tracker

Paper-tracks the **headline** Round 12 HIP-3 fade (S→M2, k=1), not the tuned S→M3 / Tue 00:00 variant. Read-only Hyperliquid public info API. No keys, wallet, or live orders.

## Rule (matches `r12/hl_wk.py` + recommended paper track in `r12/RESULTS.md`)

| Item | Value |
|------|--------|
| Universe | All Hyperliquid `xyz` (HIP-3) perps with enough 4h history |
| Weekend move W | `log(Sun 20:00 UTC open / Fri 20:00 UTC open)` |
| Daily sd | `std(last 20 days of 4h log closes) * sqrt(6)` |
| Signal | `\|W\| > 1 · sd` → fade (position opposite W) |
| Entry | Sunday 20:00 UTC (= Monday 00:00 Dubai) |
| Exit | Monday 16:00 UTC (= Monday 20:00 Dubai) |
| Size | 1× notional per name, gross ≤ 5× |
| Books | $1,000 and $2,000 (compounding) |
| Costs | 4.5 bp taker + 5 bp (top half) / 15 bp (bottom half) slip **per side**, plus funding over the hold |

Forward window starts **Fri 6 Nov 2026** (first exit Mon 9 Nov 2026 16:00 UTC). Past weekends are not counted in the forward tally.

**Keep / drop:** KEEP if after 20 weekends avg net ≥ +50 bp/trade with t ≥ 2. DROP early if avg ≤ 0 after 10 weekends.

## Commands

```bash
# Process any newly completed weekends (idempotent)
python3 $PROJECT_ROOT/hl_fade/fade.py run

# Print weekly table + running stats + decision
python3 $PROJECT_ROOT/hl_fade/fade.py report
```

Optional flags: `--db PATH`, `--start YYYY-MM-DD` (test only), `--now ISO-UTC` (test only), `--cache-dir DIR` (replay local r12-style pickles; tests only).

## Schedule

A cron/routine should call `run` then `report` after the exit candle’s open is available:

- Exit price = **open** of the Monday 16:00–20:00 UTC 4h bar.
- Earliest safe call: **Monday 20:05 Dubai (UTC+4)** (= 16:05 UTC), once that open is on the API.
- Typical job: Monday evening Dubai.

## Storage

SQLite `fade.db` in this folder (`weekends`, `trades`, `meta`). Skipped weekends are stored with a reason (API failure / candle gaps); nothing is invented.

## Notes

- Comparable with the r12 backtest: same timestamps, sd window, fee/slip/funding formula, and 1× / 5× gross cap.
- Does not touch `$PROJECT_ROOT/paper` or `$PROJECT_ROOT/recorder`.
