# Where the numbers come from

All figures are read from the author's own running paper-trading systems; nothing is estimated unless marked.

| Figure | Source | As of |
|---|---|---|
| Lane averages, strategy variant averages, 182,920 closed positions, 9,037 tokens | Paper-trader database (positions table, mode = live, status = closed), read from a consistent copy | 28 Nov 2026 (copy); lane totals and averages in the tables also quoted from the 5 Dec evening report |
| Launches in 24 h, quarantined rows, Jev paired result, regime comparison, evolution run | Launch-monitor evening report | 5 Dec 2026, about 20:12 Asia/Dubai |
| Main database size (67.0 GB), server uptime | Read-only file listing and uptime on the server | 5 Dec 2026, 23:19 Asia/Dubai |
| C1 equity, trades, signals, test progress | C1 paper-bot ledger and its status report | 5 Dec 2026, 22:39 Asia/Dubai |
| Weekend-fade results | Weekend-fade tracker ledger | 30 Nov 2026 weekend (4 weekends) |

`data/*.csv` hold the aggregated series behind the figures. Token addresses and private signal sources are not included.
