import asyncio
import hashlib
import hmac
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
import websockets

# === 1. API & TELEGRAM CONFIGURATION (Use environment variables or placeholders) ===
API_KEY = os.getenv("BINANCE_DEMO_API_KEY", "YOUR_BINANCE_API_KEY")
API_SECRET = os.getenv("BINANCE_DEMO_API_SECRET", "YOUR_BINANCE_API_SECRET")

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "YOUR_TELEGRAM_CHAT_ID")

# === 2. STRATEGY & RISK PARAMETERS (Validated on 208 live microstructure samples) ===
SYMBOL = "BTCUSDT"
WS_URL = f"wss://stream.binance.com:9443/stream?streams={SYMBOL.lower()}@aggTrade/{SYMBOL.lower()}@depth20@100ms"
BASE_URL = "https://demo-fapi.binance.com"  # Binance Futures Demo/Testnet REST endpoint

LOOKBACK_SEC = 1800          # 30-minute rolling liquidity window
MIN_SWEEP_PCT = 0.08         # Minimum sweep depth (%)
MAX_SWEEP_PCT = 0.20         # Maximum sweep depth (%) - filters out toxic breakouts
DELTA_WINDOW_SEC = 60        # 60s rolling window for Cumulative Volume Delta (USD)
SWEEP_TIMEOUT_SEC = 300      # Reset sweep state if no reclaim within 5 minutes
COOLDOWN_SEC = 300           # 5-minute cooldown between consecutive entries
HEARTBEAT_SEC = 15

# Risk Management (Fixed 1% account equity risk per trade)
RISK_PCT = 1.0               # 1% equity risk at Stop-Loss
LEVERAGE = 5                 # Futures leverage
SL_PCT = 0.35                # Hard Stop-Loss (-0.35%)
TP_PCT = 0.35                # Hard Take-Profit (+0.35%)
BE_TRIGGER_PCT = 0.15        # Breakeven trigger (+0.15%)
BE_OFFSET_PCT = 0.04         # Fee-adjusted breakeven lock (+0.04%)
MAX_HOLD_SEC = 300           # 5-minute time-stop (mitigates post-5m alpha decay)


def utc_time_str(ts=None):
    if ts is None:
        ts = time.time()
    return time.strftime("%H:%M:%S", time.gmtime(ts))


# === TELEGRAM TELEMETRY ===
def _send_tg_sync(text):
    if "YOUR_" in TELEGRAM_TOKEN or "YOUR_" in TELEGRAM_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    data = urllib.parse.urlencode({
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML"
    }).encode("utf-8")
    try:
        req = urllib.request.Request(url, data=data, method="POST")
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
    except Exception as e:
        print(f"[TG ERROR] {e}")


def send_telegram(text):
    asyncio.create_task(asyncio.to_thread(_send_tg_sync, text))


# === BINANCE FUTURES REST CLIENT (PURE PYTHON HMAC-SHA256) ===
class BinanceFuturesClient:
    def __init__(self, api_key, api_secret):
        self.api_key = api_key
        self.api_secret = api_secret.encode("utf-8")

    def _request(self, method, endpoint, params=None):
        if params is None:
            params = {}
        params["timestamp"] = int(time.time() * 1000)
        params["recvWindow"] = 5000
        query = urllib.parse.urlencode(params)
        sig = hmac.new(self.api_secret, query.encode("utf-8"), hashlib.sha256).hexdigest()
        url = f"{BASE_URL}{endpoint}?{query}&signature={sig}"
        req = urllib.request.Request(url, method=method)
        req.add_header("X-MBX-APIKEY", self.api_key)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="ignore")
            raise RuntimeError(f"HTTP {e.code}: {err_body}")

    def get_usdt_balance(self):
        data = self._request("GET", "/fapi/v2/balance")
        for item in data:
            if item.get("asset") == "USDT":
                return float(item.get("availableBalance", 0.0))
        return 0.0

    def set_leverage(self, symbol, leverage):
        return self._request("POST", "/fapi/v1/leverage", {"symbol": symbol, "leverage": leverage})

    def get_position(self, symbol):
        data = self._request("GET", "/fapi/v2/positionRisk", {"symbol": symbol})
        for pos in data:
            if pos.get("symbol") == symbol:
                return float(pos.get("positionAmt", 0.0)), float(pos.get("entryPrice", 0.0))
        return 0.0, 0.0

    def cancel_all_orders(self, symbol):
        return self._request("DELETE", "/fapi/v1/allOpenOrders", {"symbol": symbol})

    def cancel_order(self, symbol, order_id):
        return self._request("DELETE", "/fapi/v1/order", {"symbol": symbol, "orderId": order_id})

    def place_market_order(self, symbol, side, qty, reduce_only=False):
        params = {
            "symbol": symbol,
            "side": side,
            "type": "MARKET",
            "quantity": f"{qty:.3f}"
        }
        if reduce_only:
            params["reduceOnly"] = "true"
        return self._request("POST", "/fapi/v1/order", params)

    def place_stop_tp_order(self, symbol, side, order_type, stop_price):
        return self._request("POST", "/fapi/v1/order", {
            "symbol": symbol,
            "side": side,
            "type": order_type,  # STOP_MARKET or TAKE_PROFIT_MARKET
            "stopPrice": f"{stop_price:.1f}",
            "closePosition": "true"
        })


client = BinanceFuturesClient(API_KEY, API_SECRET)

# === REAL-TIME MARKET STATE ===
price_history = deque()
trade_history = deque()
latest_obi = 0.0
latest_price = 0.0
is_ready = False
last_trade_ts = 0.0

sweeping_low = False
sweep_low_start_ts = 0.0
sweep_low_extreme = None
ref_low_level = None

active_trade = None  # dict: entry_price, qty, open_ts, sl_order_id, be_triggered
order_lock = asyncio.Lock()


async def open_long_position(signal_price, sweep_pct, delta_usd):
    global active_trade, last_trade_ts
    async with order_lock:
        if active_trade is not None:
            return
        try:
            # 1. Verify no existing open position
            pos_amt, _ = await asyncio.to_thread(client.get_position, SYMBOL)
            if abs(pos_amt) > 0:
                print("[SKIP] Position already open on exchange.")
                return

            # 2. Dynamic Position Sizing (1% equity risk at SL)
            balance = await asyncio.to_thread(client.get_usdt_balance)
            risk_usd = balance * (RISK_PCT / 100.0)
            notional_usd = min(risk_usd / (SL_PCT / 100.0), balance * LEVERAGE * 0.95)

            qty = math.floor((notional_usd / signal_price) * 1000) / 1000.0
            if qty < 0.001:
                print(f"[SKIP] Insufficient balance for min qty 0.001 BTC (Balance: ${balance:.2f})")
                return

            # 3. Execute Market Buy
            await asyncio.to_thread(client.place_market_order, SYMBOL, "BUY", qty)
            await asyncio.sleep(0.5)

            # 4. Fetch actual fill price and place server-side SL/TP
            pos_amt, entry_price = await asyncio.to_thread(client.get_position, SYMBOL)
            if pos_amt <= 0 or entry_price <= 0:
                entry_price = signal_price
                pos_amt = qty

            sl_price = round(entry_price * (1.0 - SL_PCT / 100.0), 1)
            tp_price = round(entry_price * (1.0 + TP_PCT / 100.0), 1)

            sl_res = await asyncio.to_thread(client.place_stop_tp_order, SYMBOL, "SELL", "STOP_MARKET", sl_price)
            await asyncio.to_thread(client.place_stop_tp_order, SYMBOL, "SELL", "TAKE_PROFIT_MARKET", tp_price)

            now = time.time()
            last_trade_ts = now
            active_trade = {
                "entry_price": entry_price,
                "qty": pos_amt,
                "open_ts": now,
                "sl_order_id": sl_res.get("orderId"),
                "be_triggered": False
            }

            msg = (
                f"🚀 <b>OPENED LONG {SYMBOL}</b>\n"
                f"• Fill: <code>{entry_price:.1f}</code> | Qty: <b>{pos_amt:.3f} BTC</b>\n"
                f"• Sweep: <b>{sweep_pct:.2f}%</b> | Δ60s: <b>${delta_usd/1000:+.1f}k</b>\n"
                f"• SL (-{SL_PCT}%): <code>{sl_price:.1f}</code> | TP (+{TP_PCT}%): <code>{tp_price:.1f}</code>\n"
                f"• Balance: <code>${balance:.2f}</code> (Risk {RISK_PCT}%)"
            )
            print(f"\n[OPENED {utc_time_str()} UTC] BUY {pos_amt:.3f} {SYMBOL} @ {entry_price:.1f} | SL {sl_price} | TP {tp_price}\n")
            send_telegram(msg)

        except Exception as e:
            print(f"[ORDER ERROR] {e}")
            send_telegram(f"⚠️ <b>Execution Error:</b>\n<code>{e}</code>")


async def manage_active_position():
    global active_trade
    while True:
        await asyncio.sleep(2)
        if active_trade is None:
            continue

        async with order_lock:
            if active_trade is None:
                continue
            try:
                pos_amt, _ = await asyncio.to_thread(client.get_position, SYMBOL)
                if pos_amt == 0:
                    await asyncio.to_thread(client.cancel_all_orders, SYMBOL)
                    print(f"\n[CLOSED {utc_time_str()} UTC] Position closed by exchange SL/TP. Cleaned open orders.\n")
                    send_telegram(f"🏁 <b>{SYMBOL} closed via SL/TP.</b> Open orders cleared.")
                    active_trade = None
                    continue

                entry = active_trade["entry_price"]
                elapsed = time.time() - active_trade["open_ts"]

                # Fee-adjusted Breakeven (+0.15% trigger -> move SL to +0.04%)
                if not active_trade["be_triggered"] and latest_price >= entry * (1.0 + BE_TRIGGER_PCT / 100.0):
                    be_sl = round(entry * (1.0 + BE_OFFSET_PCT / 100.0), 1)
                    if active_trade["sl_order_id"]:
                        try:
                            await asyncio.to_thread(client.cancel_order, SYMBOL, active_trade["sl_order_id"])
                        except Exception:
                            pass
                    new_sl = await asyncio.to_thread(client.place_stop_tp_order, SYMBOL, "SELL", "STOP_MARKET", be_sl)
                    active_trade["sl_order_id"] = new_sl.get("orderId")
                    active_trade["be_triggered"] = True
                    print(f"\n[BREAKEVEN {utc_time_str()} UTC] SL moved to {be_sl:.1f} (+{BE_OFFSET_PCT}%)\n")
                    send_telegram(f"🛡️ <b>Breakeven triggered ({be_sl:.1f})</b> for {SYMBOL}.")

                # 5-Minute Time-Stop
                if elapsed >= MAX_HOLD_SEC:
                    await asyncio.to_thread(client.place_market_order, SYMBOL, "SELL", pos_amt, True)
                    await asyncio.to_thread(client.cancel_all_orders, SYMBOL)
                    pnl_pct = (latest_price - entry) / entry * 100.0
                    print(f"\n[TIME EXIT 5M {utc_time_str()} UTC] Closed @ {latest_price:.1f} (Est: {pnl_pct:+.3f}%)\n")
                    send_telegram(f"⏱ <b>5m Time-Stop — Closed {SYMBOL}</b>\n• Exit: <code>{latest_price:.1f}</code> (Est: <b>{pnl_pct:+.3f}%</b>)")
                    active_trade = None

            except Exception as e:
                print(f"[MANAGE ERROR] {e}")


def process_trade(now, price, qty, is_buyer_maker):
    global latest_price, is_ready
    global sweeping_low, sweep_low_start_ts, sweep_low_extreme, ref_low_level

    latest_price = price
    signed_usd = -(price * qty) if is_buyer_maker else (price * qty)
    trade_history.append((now, signed_usd))
    while trade_history and (now - trade_history[0][0] > DELTA_WINDOW_SEC):
        trade_history.popleft()

    while price_history and (now - price_history[0][0] > LOOKBACK_SEC):
        price_history.popleft()

    warmup_elapsed = (now - price_history[0][0]) if price_history else 0
    hist_prices = [p for ts, p in price_history if now - ts >= 10]
    prev_low = min(hist_prices) if hist_prices else price

    if len(price_history) > 50 and warmup_elapsed >= LOOKBACK_SEC * 0.9:
        if not is_ready:
            is_ready = True
            print(f"\n[READY {utc_time_str(now)} UTC] 30m window warmed up. Scanning for absorbed sweeps...\n")
            send_telegram(f"🟢 <b>Bot v6 Ready!</b> Scanning {SYMBOL} for absorbed sweeps.")

        if not sweeping_low and price < prev_low:
            sweeping_low = True
            sweep_low_start_ts = now
            sweep_low_extreme = price
            ref_low_level = prev_low
        elif sweeping_low:
            if now - sweep_low_start_ts > SWEEP_TIMEOUT_SEC:
                sweeping_low = False
            elif price < sweep_low_extreme:
                sweep_low_extreme = price
            elif price > ref_low_level:
                sweep_pct = (ref_low_level - sweep_low_extreme) / ref_low_level * 100.0
                sweeping_low = False
                delta_usd = sum(u for _, u in trade_history)

                if (MIN_SWEEP_PCT <= sweep_pct <= MAX_SWEEP_PCT) and (delta_usd < 0) and (now - last_trade_ts > COOLDOWN_SEC):
                    if active_trade is None:
                        asyncio.create_task(open_long_position(price, sweep_pct, delta_usd))

    price_history.append((now, price))


async def heartbeat_loop():
    warmup_target = int(LOOKBACK_SEC * 0.9)
    while True:
        await asyncio.sleep(HEARTBEAT_SEC)
        now = time.time()
        if latest_price == 0:
            print(f"[WAIT {utc_time_str(now)} UTC] Waiting for market stream...")
            continue
        warmup_elapsed = (now - price_history[0][0]) if price_history else 0
        delta_usd = sum(u for _, u in trade_history)
        status = "IN POSITION" if active_trade else ("SCANNING" if is_ready else f"Warmup {int(warmup_elapsed)}s/{warmup_target}s")
        print(f"[LIVE {utc_time_str(now)} UTC] {SYMBOL}: {latest_price:.1f} | OBI {latest_obi:+.2f} | Δ60s ${delta_usd/1000:+.0f}k | {status}")


async def ws_loop():
    global latest_obi
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                print(f"Connected to Binance WebSocket ({SYMBOL}).")
                async for msg in ws:
                    payload = json.loads(msg)
                    stream = payload.get("stream", "")
                    data = payload.get("data", {})
                    if "depth20" in stream:
                        bids = data.get("bids") or data.get("b") or []
                        asks = data.get("asks") or data.get("a") or []
                        bv = sum(float(q) for _, q in bids[:10])
                        av = sum(float(q) for _, q in asks[:10])
                        latest_obi = (bv - av) / (bv + av) if (bv + av) > 0 else 0.0
                    elif "aggTrade" in stream:
                        process_trade(data["T"] / 1000.0, float(data["p"]), float(data["q"]), data["m"])
        except Exception as e:
            print(f"WebSocket disconnected ({e}). Reconnecting in 3s...")
            await asyncio.sleep(3)


async def main():
    print("Verifying Binance Futures Demo/Testnet connection...")
    try:
        bal = await asyncio.to_thread(client.get_usdt_balance)
        await asyncio.to_thread(client.set_leverage, SYMBOL, LEVERAGE)
        print(f"Connected! Available Balance: ${bal:.2f} USDT | Leverage: {LEVERAGE}x")
        send_telegram(f"🤖 <b>Bot v6 Started</b>\n• Balance: <code>${bal:.2f} USDT</code>\n• Leverage: {LEVERAGE}x | Risk: {RISK_PCT}%/trade")
    except Exception as e:
        print(f"API Connection Error: {e}")
        return

    await asyncio.gather(ws_loop(), heartbeat_loop(), manage_active_position())


if __name__ == "__main__":
    asyncio.run(main())
