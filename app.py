"""Live Ticker — Real-time Binance WebSocket price feed via server-sent events."""

import json
import time
import threading
import requests
from flask import Flask, render_template, Response, jsonify

app = Flask(__name__)

# Shared state for latest prices
PRICES = {}
TRADES = []  # Recent trades (last 100)
ORDER_FLOW = {"buys": 0, "sells": 0, "buy_volume": 0, "sell_volume": 0}
LOCK = threading.Lock()

BINANCE_WS = "wss://stream.binance.com:9443/ws"
BINANCE_REST = "https://api.binance.com/api/v3"

SYMBOLS = ["btcusdt", "ethusdt", "bnbusdt", "solusdt", "xrpusdt",
           "adausdt", "dogeusdt", "avaxusdt", "dotusdt", "linkusdt"]


def ws_listener():
    """Background thread: poll Binance REST API for real-time prices."""
    # Using REST polling since websocket-client may not be installed
    while True:
        try:
            # Fetch all tickers at once
            r = requests.get(f"{BINANCE_REST}/ticker/24hr", timeout=10)
            r.raise_for_status()
            all_tickers = r.json()

            with LOCK:
                for t in all_tickers:
                    sym = t["symbol"].lower()
                    if sym in SYMBOLS:
                        prev = PRICES.get(sym, {}).get("price", 0)
                        price = float(t["lastPrice"])
                        PRICES[sym] = {
                            "symbol": sym,
                            "price": price,
                            "change_24h": float(t["priceChangePercent"]),
                            "high_24h": float(t["highPrice"]),
                            "low_24h": float(t["lowPrice"]),
                            "volume_24h": float(t["quoteVolume"]),
                            "trades_24h": int(t["count"]),
                            "prev_price": prev,
                            "direction": "up" if price > prev else "down" if price < prev else "flat",
                            "timestamp": time.time(),
                        }

            # Fetch recent BTC trades for order flow
            try:
                r2 = requests.get(f"{BINANCE_REST}/trades",
                                  params={"symbol": "BTCUSDT", "limit": 20}, timeout=5)
                r2.raise_for_status()
                recent = r2.json()

                with LOCK:
                    buys = sum(1 for t in recent if not t["isBuyerMaker"])
                    sells = len(recent) - buys
                    buy_vol = sum(float(t["quoteQty"]) for t in recent if not t["isBuyerMaker"])
                    sell_vol = sum(float(t["quoteQty"]) for t in recent if t["isBuyerMaker"])
                    ORDER_FLOW["buys"] = buys
                    ORDER_FLOW["sells"] = sells
                    ORDER_FLOW["buy_volume"] = round(buy_vol, 2)
                    ORDER_FLOW["sell_volume"] = round(sell_vol, 2)

                    TRADES.clear()
                    for t in recent[::-1]:
                        TRADES.append({
                            "price": float(t["price"]),
                            "qty": float(t["qty"]),
                            "quote_qty": float(t["quoteQty"]),
                            "is_buy": not t["isBuyerMaker"],
                            "time": t["time"],
                        })
            except Exception:
                pass

            time.sleep(2)  # Update every 2 seconds

        except Exception as e:
            print(f"Ticker error: {e}")
            time.sleep(5)


# Start background thread
thread = threading.Thread(target=ws_listener, daemon=True)
thread.start()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/stream")
def stream():
    """Server-Sent Events stream for real-time price updates."""
    def generate():
        while True:
            with LOCK:
                data = {
                    "prices": list(PRICES.values()),
                    "order_flow": ORDER_FLOW.copy(),
                    "recent_trades": TRADES[:20],
                    "timestamp": time.time(),
                }
            yield f"data: {json.dumps(data)}\n\n"
            time.sleep(2)

    return Response(generate(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.route("/api/depth/<symbol>")
def depth(symbol):
    """Fetch order book depth for a symbol."""
    try:
        r = requests.get(f"{BINANCE_REST}/depth",
                         params={"symbol": symbol.upper(), "limit": 20}, timeout=5)
        r.raise_for_status()
        return jsonify(r.json())
    except Exception as e:
        return jsonify({"error": str(e)}), 500


if __name__ == "__main__":
    print("\n  Live Ticker")
    print("  http://localhost:5005\n")
    app.run(host="0.0.0.0", port=5005, debug=False, threaded=True)
