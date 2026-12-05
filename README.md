# Building with Grok Bot: an always-on trading research lab

> **Everything in this repository is PAPER TRADING and research.** No real orders were placed, no exchange or wallet keys are used, and nothing here is financial advice. All results below are simulated, and the headline result is that most of it does **not** beat break-even. That is the point: the lab exists to find out, with enough rigour to believe the answer.

Two systems, built and operated with [Grok Bot](https://grok.com) from 10 Oct 2026, are described here. Figures are from the box and the server as of **5 Dec 2026 (Asia/Dubai)** unless a date says otherwise.

| | Dobby: launch-monitor | $100 PROFIT: C1 research |
|---|---|---|
| What | Always-on Solana/EVM memecoin launch logger, paper trader, daily strategy-evolution loop | Walk-forward backtests of thousands of rules on large-cap crypto/stocks, plus live paper bots |
| Live since | 10 Oct 2026 (server up 8 weeks) | 2 Nov 2026 (33.5 days of live paper) |
| Scale | ~42,100 launches in 24 h across 8 launchpads; 182,920 closed paper positions across 31 strategy variants on 9,037 tokens (to 28 Nov); main database 67.0 GB | 12 research rounds; live recorder of 20 market-data channels; 9,664 five-minute bars processed |
| Result | Baseline lanes average 0.90x to 0.97x per 1.00 stake: below break-even | C1: +22.9% on a $1,000 paper book in 33 days, **test still pending** (34 of 100 signals); weekend-fade: negative so far (4 of 20 weekends) |

## 1. Dobby: an always-on launch-monitor and paper-trading engine

### Architecture

```mermaid
flowchart LR
  subgraph Ingest["Ingestion (always on)"]
    PP[pump.fun websocket]
    GRPC[On-chain gRPC feed]
    LL[Raydium LaunchLab: StonkFun, bonk.fun]
    DBC[Meteora DBC and star.fun presales]
    RH[Robinhood chain: Pons V2, Doppler, Uniswap v4 hooks]
    TG[Private Telegram readers, read-only]
  end
  PP --> MON[launch-monitor process]
  GRPC --> MON
  LL --> MON
  DBC --> MON
  RH --> MON
  TG --> MON
  MON --> SNAP[Snapshotter: 1m, 5m, 15m checkpoints, 1h, 6h, 24h outcomes]
  SNAP --> LAB[Labels: ran-2x, ran-5x, dumped-70, held, rug]
  MON --> SCAN[Scanner: lane1 and first_alert alerts]
  SCAN --> PAPER[Paper trader: on-chain reserve fill model]
  TG --> PAPER
  PAPER --> LANES[5 lanes x many exit strategies]
  LANES --> EVO[Daily strategy evolution]
  EVO -->|paired test, Holm, B9 gate| REG[(registry.json)]
  REG --> PAPER
  PAPER --> JEV[Jev gate: frozen external model, report-only]
  LANES --> REP[Evening report and scanner reviews]
  REP --> ME[Owner, in chat]
  AUD[Dobby Review: auditor bot] -. read-only nightly copy, pre-registered tests .-> LANES
```

### Ingestion
- **pump.fun**: PumpPortal websocket plus an on-chain gRPC (Yellowstone) feed, deduplicated into one launch record per token.
- **Raydium LaunchLab**: StonkFun, StonkFun reward, bonk.fun and other platforms, identified from the launch program's logs and the platform config.
- **Meteora DBC and star.fun presales**: bonding-curve state read directly from chain; graduation detected when curve progress reaches 1.
- **Robinhood chain (4663)**: Pons V2 launches, Doppler Airlock creates and Uniswap v4 pool initialisations by hook, via log polling with an adaptive window and a persisted cursor.
- **Private Telegram signal groups**: read-only readers (no sends, no read receipts). Their identities and code are deliberately excluded from this repo; in the code they appear as `channel_A` / `channel_B`.
- **Last 24 h (5 Dec evening report)**: pump.fun 38,854; meteora-dbc 1,600; Robinhood Doppler 485; stonkfun-reward 449; launchlab-other 342; pons-v2 244; bonk.fun 76; stonkfun 65. Total about 42,115.

### Snapshotting and labels
Every new token is sampled at 1, 5 and 15 minutes (price, market cap, liquidity, holders, top-10 share, developer share, early-buy counts, socials, developer history) and its outcome recorded at 1 h, 6 h and 24 h (return vs launch, vs peak, liquidity pulled, graduated). Prices come from DexScreener and GeckoTerminal with throttling and a per-host circuit breaker. Rows that fail validation are quarantined and excluded from every number: 88,508 as of 5 Dec.

### Paper lanes and the fill model
Paper positions are keyed by (lane, strategy, token). Five lanes: `lane1_2nd_va` and `first_alert` (the engine's own alerts) and three lanes fed by external signal channels (two channels plus one sub-lane). The control strategy is `m3_exit` (sell 3 minutes after entry); 1.00x is break-even. Fills are priced from on-chain pool reserves for Raydium CPMM and AMM v4, Meteora DAMM v1 and v2, DLMM bins and CLMM ticks, with a landing delay, per-side fee, failure probability and stale-price guards. Each position records the strategy version and a config hash.

### The daily strategy-evolution loop (code in `launch-monitor/paper/evolve/`)
1. Generate about 8 new exit-strategy variants (a hypothesis bank first, then mutations).
2. Replay every control and variant over past alerts with 1-minute candles; train and holdout days alternate by Dubai day.
3. Promote a variant into a lane only if the **paired, coin-by-coin** test against `m3_exit` passes: at least 80 pairs, at least 7 finished days, positive on at least 60% of days, mean above 1.00, day-clustered confidence interval above 0 with **Holm step-down** correction for multiple testing.
4. Promotion and demotion in a lane are closed unless replay matches live results to within 3 points (the **B9 gate**); a stale or missing gate file counts as closed.
5. Unproven variants "explore" for at most 21 days; no more than 8 non-control variants in paper; flagged variants are never deleted automatically (only the owner deletes).

Today's run (5 Dec): 0 new variants, 0 promoted, 0 demoted. No variant has been proven.

### The Jev gate
`jev_p3` asks an external trading-decision model (version pinned, frozen rules, every call logged) whether to take each trade; the rule is "take if P(yes) is at or above the 80th percentile of its last 200 answers". Paired on 11,003 coins over 44 days: whole-strategy Jev 0.983x vs `m3_exit` 0.930x (difference +0.053, interval 0.041 to 0.065), but the taken trades alone average 0.933x (below 1.00), so it is reported as unproven. The auditor bot later found that a free model built from the same 14 inputs reproduces about 91% of Jev's decisions, and that Jev's score ranks 5x runners barely above a coin flip (0.511).

### Dobby Review: an independent auditor bot
A second Grok Bot reviews the first. It rebuilt the replay maths, wrote **pre-registered** offline tests (exit rules, a nearest-neighbour model, market-regime filters, a Jev surrogate, runner forensics) with holdout guards that refuse to run before a set date, and froze models by checksum before the holdout. Its nightly job copies the server databases and raw trades read-only to a separate box (02:30 Dubai, hard stop 03:10, no step during maintenance windows, integrity check on every restore). A standing rule says live code changes and restarts need the owner's approval **in Dobby's own chat**: a relayed approval from another bot does not count.

### Honest results

![Cumulative average multiple by lane](docs/figures/lane_lifetime_avg_multiple.svg)

| Lane (baseline `m3_exit`, 5 Dec) | Closed trades | Average multiple |
|---|---|---|
| first_alert | 2,404 | 0.970x |
| lane1_2nd_va | 623 | 0.933x |
| channel_A | 9,238 | 0.914x |
| channel_B | 746 | 0.899x |

![Strategy variants](docs/figures/strategy_variants_avg_multiple.svg)

- Of the 30 strategy variants with at least 300 closed paper trades (to 28 Nov), **none** averages 1.00x; the best is 0.954x.
- Own picks vs matched-random coins over 7 days: -0.005 (interval -0.026 to 0.017), so no measurable selection edge.
- Live alerts' 3x hit rate at 24 h is 21%, against 23% for coins the engine skips.
- Replay vs live paper gap is about 0 overall (-0.007 over 7 days).

### Operational lessons
SQLite "database is locked" storms from maintenance jobs (fixed by writing in small batches with pauses); a hot-restart wiping an in-memory pool cache and spiking RPC calls (fixed with a persisted cache); and a validation job running past its time limit.

## 2. $100 PROFIT: walk-forward research and live paper experiments

### The research
Brief: find the best risk-adjusted way to make $100 a day from $1,000 with automated trading. Twelve documented rounds backtested thousands of rule variants (one round about 27,000 stop/trailing-stop combinations; others 1,900 and 3,100 variants) across BTC, ETH and SOL perpetuals plus US stocks and index ETFs: momentum, volume spikes, grid, funding carry, opening-range, options income, listings, delisting shorts and more. Every rule was tuned on one year, then checked on years it had never seen, with fees and slippage (about 0.14% per round trip, later refined to about 0.10% when entering with limit orders). Conclusion: **nothing came close to $100 a day**; real edges were 0.01% to 0.08% per trade against 0.14% costs. A later audit found look-ahead in one round's Pendle estimates, and those numbers were withdrawn and said so on the Page.

### C1: ETH volume-spike momentum paper bot (`c1-research/paper/`)
Rule: 15-minute volume above 12x the 24-hour median and a move over 0.8% in the same direction; post-only limit entry; 2% stop, half off at +1R with stop to break-even, trail at 3x ATR, rest at +2R or 24 h. Three paper books ($1,000 maker, $2,000 maker, $1,000 taker), risk 2% per trade, daily and drawdown kill switches. Public market data only, with Binance, Bybit and OKX failover. State survives restarts and the bot replays every missed 5-minute bar. `validate.py` reproduces the backtest: 159 of 159 taker trades identical, Nov 2025 to Nov 2026.

![C1 equity](docs/figures/c1_equity_daily.svg)

| As of 5 Dec 22:39 Dubai | Value |
|---|---|
| Running | 33.5 days (since 2 Nov) |
| `maker_1000` equity | $1,229.14 (+22.91%), peak = current, max drawdown 5.3% |
| `taker_1000` equity | $1,221.56 (+22.16%) |
| Qualifying 5-minute bars | 103 (45 distinct spikes) |
| Orders placed (primary book) | 34 of 100 needed; 33 filled, 1 missed (97%) |
| Closed maker trades | 33: 21 winners; average +64.5 bp net |
| Exits | 10 at +2R (+296 bp), 11 trail (-12 bp), 6 stops (-209 bp), 5 break-even (+99 bp), 1 time (+59 bp) |

**Test plan (pre-registered):** after 100 acted-on signals or 6 months, pass only if fill rate is at least 60%, average net is at least +5 bp per filled trade, and the missed trades were not the best ones. Verdict: **pending**. Caveats stated in the code: queue position is not modelled, so trade-through fills are optimistic, and 33 trades is a small sample.

### Data recorder (`c1-research/recorder/`)
Records 20 live channels (Binance, Bybit, OKX and Deribit trades, books, liquidations, mark price, open interest, funding and volatility) to compressed files, with a free-disk pause guard.

### Hyperliquid weekend-fade tracker (`c1-research/hl_fade/`)
Fades large weekend moves in Hyperliquid HIP-3 perps: entry Sunday 20:00 UTC, exit Monday 16:00 UTC, costs 4.5 bp taker plus 5 to 15 bp slippage per side plus funding. **Keep** only if after 20 weekends the average is at least +50 bp per trade with t at least 2; **drop early** if the average is zero or negative after 10 weekends. Status after 4 weekends and 15 trades: average -40.7 bp, t = -0.46, 7 winners; paper books at $906.14 and $1,812.29. It reports every Monday evening, including empty weeks.

## 3. How Grok Bot was used

| Grok Bot feature | How it was used |
|---|---|
| Routines | Launch-monitor keep-alive, daily strategy evolution, evening report (about 19:30 Dubai), periodic scanner self-reviews, nightly read-only copy (02:30), Monday weekend-fade report, bot keep-alive after box resets |
| Multi-bot coordination | Dobby (builder/operator), Dobby Review (auditor), and a research bot that read the other bots' work; proposals and change summaries are exchanged by message, with approvals required in the owner's chat |
| Skills | A custom `daily-token-list-analysis` skill that turns the owner's daily token list into a ledger with forward-labelled outcomes and a critical review |
| Cloud deploy | Code deployed to a self-managed VPS over SSH with checksum manifests per deploy, a watchdog, and continuous database replication with test restores |
| Pages | Research and decision pages (proposals, the "$100 a day" report, an app-comparison page) |
| Subagents, X API, Apify | Parallel research tasks; X search for research pages; an Apify scraper for a separate personal data task (not part of this repo) |
| A Grok model inside the system | A chart-reading experiment under a 150-reads-a-day cap ($4.61 lifetime spend by 29 Oct), currently disabled |

## 4. Repository guide

```
launch-monitor/   representative modules (not runnable end to end): sources, lib, cost model, the evolution loop and its statistics, the Jev client
c1-research/      C1 paper bot (core, bot, report, validate), data recorder, weekend-fade tracker, backtest scaffolding
data/             real aggregated CSVs behind the figures (no token addresses, no private channels)
docs/             architecture and notes
```

Excluded on purpose: the private signal-channel readers and their data, the trader that wires them in, all databases and raw data, every credential and endpoint, server addresses, and anything personal. Lane names `channel_A` / `channel_B` replace the private sources. Secrets are read from environment variables only (`JEV_API_KEY`, `CHAINSTACK_GRPC_URL` / `CHAINSTACK_GRPC_TOKEN`, `ALCHEMY_KEY`).

## 5. What I would claim, and what I would not
Claim: a working, monitored, multi-bot research platform with pre-registered tests and honest negative results, built and run on Grok Bot. Do not claim: live profit, a proven edge, or open-source maintenance.

This repository is released under the MIT License. See `LICENSE`.
