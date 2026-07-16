# mean-reversion-bot

[Portfolio](https://mouhamadou-dji.github.io/reapfx-landing/) · [Rate card](https://mouhamadou-dji.github.io/reapfx-landing/#rates) · [Contact](https://mouhamadou-dji.github.io/reapfx-landing/#contact)

Long-only spot bot for Coinbase Advanced Trade — trades Bollinger Band mean reversion on BTC-USD, ETH-USD, and SOL-USD (or any USD/USDC pair).

**Design law: react · limit · exit.** No discretion, no manual overrides once running.

## Strategy

- **Indicator:** Bollinger Bands (SMA ± N×StdDev) on 15-minute closes
- **Entry:** close crosses below the lower band, bandwidth above a minimum volatility floor, RSI confirms oversold, no existing position
- **Exit:** price reverts back to the SMA (take-profit), a fixed stop-loss percentage, or a max-hold timeout

Spot only — no leverage, no liquidation risk, no funding rate.

## Safety

- JWT (ES256) authentication per the Coinbase v3 standard; the EC private key is never logged or stored as a plain string
- One order in flight at a time via an asyncio lock, with an order journal cleared only on confirmed fill
- Spread gate and stale-candle guard before any entry
- Daily loss limit as a percentage of balance
- Emergency sell on shutdown to avoid leaving a position open unattended

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env
```

Create an Advanced Trade API key at [coinbase.com/settings/api](https://www.coinbase.com/settings/api) and pull the key name and EC private key from the downloaded JSON into `.env`.

## Run

```bash
python3 bot.py
```

## Disclaimer

Trading involves risk of loss. This is a personal research project, not financial advice — review the code and test on a small size before running unattended.
