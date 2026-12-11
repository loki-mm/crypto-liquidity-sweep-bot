# High-Frequency Liquidity Sweep & Order Flow Absorption System

An end-to-end quantitative research and automated execution pipeline designed to detect short-term liquidity sweeps, filter out toxic order flow (adverse selection), and capture 5-minute mean-reversion alpha on Binance (`BTCUSDT`).

---

## 1. Trading Hypothesis
In liquid crypto markets, short-term support/resistance levels frequently experience stop-runs (*Liquidity Sweeps*). Naive mean-reversion fails due to **Adverse Selection**—entering against genuine breakouts or aggressive institutional liquidation (*toxic flow*).

This system uses real-time **Market Microstructure** features to separate **absorbed sweeps** (passive liquidity providers soaking up aggressive market orders) from **true breakouts**:
- **Sweep Depth (%):** Distance breached beyond the 30-minute rolling low/high before reclaiming.
- **60s Cumulative Volume Delta (USD):** Net aggressive market buy/sell flow over the past 60 seconds.
- **Order Book Imbalance (OBI Top 10):** Real-time Bid/Ask volume skew across the top 10 L2 price levels.

---

## 2. Empirical Research & Feature Validation
A live Python `asyncio` collector streamed `aggTrade` and `depth20@100ms` feeds continuously for **~38 hours** across `BTCUSDT`, `ETHUSDT`, and `SOLUSDT`, logging **208 sweep events** and tracking forward returns at **1m, 5m, and 15m**.

| Filter Layer / Segment | Samples ($N$) | 5m Win Rate | 5m Mean Return | 15m Mean Return | Key Finding |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Unfiltered (All Signals)** | 208 | 50.5% | +0.027% | -0.015% | Below ~0.04% round-trip fee threshold |
| **Toxic Flow (`Sweep > 0.20%`)** | 71 | 40.8% | -0.015% | -0.056% | True breakouts / falling knives — **Filtered out** |
| **Depth Filter (`0.08% – 0.20%`)** | 137 | 55.5% | +0.050% | +0.007% | Positive expectancy post-fees |
| **Depth `<= 0.20%` + Absorption** | 89 | 60.7% | +0.098% | -0.016% | Expectancy nearly doubles |
| **Core Setup (`BULL <= 0.20%` + `Δ60s < 0`)** | 55 | **65.5%** | **+0.142%** | -0.063% | **3.5x** round-trip fees (`BTCUSDT` subset: **+0.211%**) |

### Key Quantitative Takeaways
- **Alpha Decay:** Edge peaks sharply around the **5-minute** mark and turns negative by **15 minutes**, dictating a strict 5-minute holding window.
- **Asset Selection:** `BTCUSDT` delivered the most consistent post-fee alpha; `ETHUSDT` exhibited high noise and negative expectancy across all horizons and was excluded.
- **Data Integrity:** Cross-checking against TradingView CFD feeds (`OANDA:BTCUSD`) confirmed that tick-volume proxies degrade absorption accuracy compared to native exchange L2/`aggTrade` streams.

---

## 3. Risk Management & MFE/MAE Optimization
Historical simulation in **Pine Script v5** (59 closed trades) revealed two primary PnL leaks:
1. **Unprotected Drawdowns:** 16/59 trades experienced MAE `<= -0.50%` without a hard stop.
2. **Unrealized Gain Reversals:** 10/30 losing trades reached MFE `>= +0.15%` before reversing into losses.

**Implemented Controls:**
- **Hard Stop-Loss:** `-0.35%` | **Take-Profit:** `+0.35%`
- **Fee-Adjusted Breakeven:** Automatically moves SL to `+0.04%` once price reaches `+0.15%`.
- **Time-Stop:** Forces market exit at `T + 5m` to eliminate post-5m alpha decay.

---

## 4. System Architecture & Execution Engine
- **Data Ingestion (`websockets` + `asyncio`):** Asynchronous ingestion of Binance `aggTrade` and `depth20@100ms` streams with automatic reconnect handling.
- **Execution (`Binance Futures Demo/Testnet REST API`):** Lightweight `HMAC-SHA256` signed client built with Python standard libraries.
- **Dynamic Position Sizing:** Automatically queries available USDT balance and sizes each trade so a `-0.35%` stop-out equals exactly **1% account equity risk**.
- **Server-Side Safeguards:** Places `STOP_MARKET` and `TAKE_PROFIT_MARKET` orders on the exchange immediately upon fill, manages automated breakeven updates, and executes `cancel_all_orders` upon exit.
- **Telemetry:** Real-time Telegram notifications for entries, breakeven triggers, time-exits, and error alerts.

---

## 5. Tech Stack
- **Languages:** Python 3, Pine Script v5
- **Libraries & APIs:** `asyncio`, `websockets`, `pandas`, `matplotlib`, `hmac`/`hashlib`, Binance REST & WebSocket APIs, Telegram Bot API
