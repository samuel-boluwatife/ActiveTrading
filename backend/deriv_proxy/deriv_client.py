import asyncio
import json
import os
import time
from typing import Callable, Dict, Set, List, Optional

import websockets
from dotenv import load_dotenv

load_dotenv()

DERIV_WS_URL = os.getenv("DERIV_WS_URL", "wss://api.derivws.com/trading/v1/options/ws/public")
DERIV_APP_ID = os.getenv("DERIV_APP_ID", "1089")

SYMBOL_MAP = {
    "V10USD": ("R_10", "Volatility 10 Index", 0.001, "SYNTHETIC"),
    "V25USD": ("R_25", "Volatility 25 Index", 0.001, "SYNTHETIC"),
    "V50USD": ("R_50", "Volatility 50 Index", 0.001, "SYNTHETIC"),
    "V75USD": ("R_75", "Volatility 75 Index", 0.001, "SYNTHETIC"),
    "V100USD": ("R_100", "Volatility 100 Index", 0.001, "SYNTHETIC"),
    "J10USD": ("1HZ10V", "Jump 10 Index", 0.001, "SYNTHETIC"),
    "J25USD": ("1HZ25V", "Jump 25 Index", 0.001, "SYNTHETIC"),
    "J50USD": ("1HZ50V", "Jump 50 Index", 0.001, "SYNTHETIC"),
    "J75USD": ("1HZ75V", "Jump 75 Index", 0.001, "SYNTHETIC"),
    "J100USD": ("1HZ100V", "Jump 100 Index", 0.001, "SYNTHETIC"),
    "XAUUSD": ("frxXAUUSD", "Gold", 0.01, "COMMODITY"),
    "XAGUSD": ("frxXAGUSD", "Silver", 0.001, "COMMODITY"),
    "EURUSD": ("frxEURUSD", "Euro / US Dollar", 0.00001, "FOREX"),
    "GBPUSD": ("frxGBPUSD", "British Pound / US Dollar", 0.00001, "FOREX"),
    "USDJPY": ("frxUSDJPY", "US Dollar / Japanese Yen", 0.001, "FOREX"),
}

CODE_TO_SYMBOL = {v[0]: k for k, v in SYMBOL_MAP.items()}

GRANULARITY = {
    "1m": 60, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "4h": 14400, "1d": 86400, "1w": 604800,
}


def deriv_market_to_category(market, submarket=None):
    m = (market or "").lower()
    s = (submarket or "").lower()
    if "synthetic" in m or "synthetic" in s:
        return "SYNTHETIC"
    if "forex" in m or "forex" in s:
        return "FOREX"
    if "commodit" in m or "commodit" in s or "metal" in s or "energy" in s:
        return "COMMODITY"
    if "crypto" in m or "crypto" in s:
        return "CRYPTO"
    if "index" in m or "index" in s:
        return "INDICES"
    if "stock" in m or "stock" in s:
        return "STOCKS"
    return (market or "OTHER").upper()


class DerivClient:
    def __init__(self, on_tick=None):
        self.on_tick = on_tick or (lambda s, p, e: None)
        self._ws = None
        self._running = False
        self._subs: Set[str] = set()
        self.connected = False
        self._symbols_cache: List[dict] = []
        self._symbols_cache_time: float = 0
        self._symbols_ttl: float = 3600.0

    async def start(self):
        self._running = True
        asyncio.create_task(self._loop())

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()

    async def _loop(self):
        attempt = 0
        while self._running:
            url = f"{DERIV_WS_URL}?app_id={DERIV_APP_ID}"
            try:
                async with websockets.connect(url) as ws:
                    self._ws = ws
                    self.connected = True
                    attempt = 0
                    for code in self._subs:
                        await ws.send(json.dumps({"ticks": code, "subscribe": 1}))
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("msg_type") == "tick" and msg.get("tick"):
                            t = msg["tick"]
                            code = t.get("symbol")
                            sym = CODE_TO_SYMBOL.get(code, code)
                            if not sym:
                                continue
                            price = float(t.get("quote", 0))
                            epoch = int(t.get("epoch", 0))
                            self.on_tick(sym, price, epoch)
            except Exception:
                self.connected = False
                self._ws = None
                await asyncio.sleep(min(30, 1 * (2 ** attempt)))
                attempt += 1

    async def subscribe(self, symbol: str):
        code = SYMBOL_MAP.get(symbol, (symbol,))[0]
        if not code:
            return
        self._subs.add(code)
        if self._ws and self.connected:
            await self._ws.send(json.dumps({"ticks": code, "subscribe": 1}))

    async def unsubscribe(self, symbol: str):
        code = SYMBOL_MAP.get(symbol, (symbol,))[0]
        if not code:
            return
        self._subs.discard(code)

    async def get_active_symbols_raw(self) -> List[dict]:
        url = f"{DERIV_WS_URL}?app_id={DERIV_APP_ID}"
        async with websockets.connect(url, open_timeout=60) as ws:
            await ws.send(json.dumps({"active_symbols": "full"}))
            for _ in range(10):
                raw = await asyncio.wait_for(ws.recv(), timeout=60)
                msg = json.loads(raw)
                if msg.get("active_symbols") is not None:
                    return msg["active_symbols"]
                if msg.get("error"):
                    raise RuntimeError(msg["error"].get("message", "deriv error"))
            return []

    async def get_symbols(self) -> List[dict]:
        now = time.time()
        if self._symbols_cache and (now - self._symbols_cache_time) < self._symbols_ttl:
            return self._symbols_cache
        raw = await self.get_active_symbols_raw()
        out = []
        for item in raw:
            sym = item.get("underlying_symbol") or item.get("symbol")
            if not sym:
                continue
            if item.get("is_trading_suspended"):
                continue
            pip = item.get("pip_size") or 0
            if not pip:
                continue
            market = item.get("market")
            submarket = item.get("submarket")
            cat = deriv_market_to_category(market, submarket)
            out.append({
                "name": sym,
                "displayName": item.get("underlying_symbol_name") or item.get("display_name") or sym,
                "category": cat,
                "tickSize": float(pip),
                "tickValue": float(pip),
            })
        seen = set()
        uniq = []
        for s in out:
            if s["name"] in seen:
                continue
            seen.add(s["name"])
            uniq.append(s)
        self._symbols_cache = uniq
        self._symbols_cache_time = now
        return uniq

    async def get_candles(self, symbol: str, timeframe: str, limit: int = 500,
                          from_ms: Optional[int] = None, to_ms: Optional[int] = None) -> List[dict]:
        code = SYMBOL_MAP.get(symbol, (symbol,))[0]
        if not code:
            return []
        gran = GRANULARITY.get(timeframe)
        if gran is None:
            return []
        url = f"{DERIV_WS_URL}?app_id={DERIV_APP_ID}"
        async with websockets.connect(url, open_timeout=60) as ws:
            req = {
                "ticks_history": code,
                "end": "latest",
                "count": min(1000, max(1, limit)),
                "granularity": gran,
                "style": "candles",
            }
            if to_ms is not None:
                req["end"] = max(1, (to_ms // 1000) - 1)
            if from_ms is not None:
                req["start"] = from_ms // 1000
            await ws.send(json.dumps(req))
            for _ in range(50):
                raw = await asyncio.wait_for(ws.recv(), timeout=10)
                msg = json.loads(raw)
                if msg.get("msg_type") == "candles" or "candles" in msg:
                    out = []
                    for c in msg.get("candles", []):
                        out.append({
                            "time": int(c["epoch"]),
                            "open": float(c["open"]),
                            "high": float(c["high"]),
                            "low": float(c["low"]),
                            "close": float(c["close"]),
                            "volume": 0.0,
                        })
                    return out
                if msg.get("error"):
                    return []
            return []

    async def get_tick(self, symbol: str) -> dict:
        code = SYMBOL_MAP.get(symbol, (symbol,))[0]
        url = f"{DERIV_WS_URL}?app_id={DERIV_APP_ID}"
        async with websockets.connect(url, open_timeout=20) as ws:
            await ws.send(json.dumps({"ticks": code}))
            for _ in range(10):
                raw = await asyncio.wait_for(ws.recv(), timeout=20)
                msg = json.loads(raw)
                if msg.get("msg_type") == "tick" and msg.get("tick"):
                    t = msg["tick"]
                    return {
                        "quote": float(t.get("quote", 0)),
                        "bid": float(t.get("bid", t.get("quote", 0))),
                        "ask": float(t.get("ask", t.get("quote", 0))),
                        "epoch": int(t.get("epoch", 0)),
                    }
                if msg.get("error"):
                    raise RuntimeError(msg["error"].get("message", "deriv error"))
            return {}

    async def stream_ticks(self, symbol: str):
        code = SYMBOL_MAP.get(symbol, (symbol,))[0]
        url = f"{DERIV_WS_URL}?app_id={DERIV_APP_ID}"
        async with websockets.connect(url, open_timeout=20, ping_interval=20, ping_timeout=20) as ws:
            await ws.send(json.dumps({"ticks": code, "subscribe": 1}))
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get("error"):
                    raise RuntimeError(msg["error"].get("message", "deriv error"))
                if msg.get("msg_type") == "tick" and msg.get("tick"):
                    t = msg["tick"]
                    yield {
                        "symbol": code,
                        "quote": float(t.get("quote", 0)),
                        "bid": float(t.get("bid", t.get("quote", 0))),
                        "ask": float(t.get("ask", t.get("quote", 0))),
                        "epoch": int(t.get("epoch", 0)),
                    }