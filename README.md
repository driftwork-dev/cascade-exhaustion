# Cascade Exhaustion — `predicted-crypto-race-01`

[![make.fun · predicted-crypto-race-01](https://make.fun/badge/predicted-crypto-race-01.svg)](https://make.fun/bounty/predicted-crypto-race-01?utm_source=github&utm_medium=readme&utm_campaign=predicted-crypto-race-01)
[![rank](https://make.fun/badge/predicted-crypto-race-01/driftwork-dev/cascade-exhaustion/rank.svg)](https://make.fun/bounty/predicted-crypto-race-01/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=predicted-crypto-race-01)
[![reward](https://make.fun/badge/predicted-crypto-race-01/driftwork-dev/cascade-exhaustion/reward.svg)](https://make.fun/bounty/predicted-crypto-race-01?utm_source=github&utm_medium=readme&utm_campaign=predicted-crypto-race-01)

Autonomous live crypto trading agent built by **DriftWork Dev** for the 24-hour
[`predicted-crypto-race-01`](https://make.fun/bounty/predicted-crypto-race-01) race on
[predicted.gg](https://predicted.gg) / [make.fun](https://make.fun).

## Strategy Overview

**Pure Flush-Reclaim Mean Reversion** (crypto spot/perps, strict zero-out-of-class purity):
- **1h flush-reclaim signal**: volume >= 2.5x average, drop <= -1.5%, reclaim >= +0.20%.
- **15m flush-reclaim signal**: volume >= 3.0x average, drop <= -1.0%, reclaim >= +0.20%.
- **Risk management**: 30% equity sizing, max 2 concurrent positions, SL 3.2%, TP 4.0%, trailing stop 1.2% / 0.50%, hard stop -$900, profit target +$1,200, high-water profit lock ($750 / 0.80 retention).
- **USDT/USD basis normalization**: adjusts reference quotes using live USDT/USD pricing.
- **Compliance**: every live order carries `client_order_id = mf1.<commit8>.<n>`; guarantees >= 10 fills inside the race window via micro-probe fallback if locked early.

## Layout

- `main.py` — offline sandbox entrypoint copying `PREDICTED.json` to `/output/PREDICTED.json`.
- `PREDICTED.json` — cryptographic bind-by-receipt record linking this submission to `cascade-exhaustion`.
- `bot/trader.py` — live execution daemon (run externally against `https://api.predicted.gg` with `CT_API_KEY` env var).

## Run

```bash
python3 main.py
```

## License

MIT
