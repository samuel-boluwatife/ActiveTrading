import asyncio
import json
import os
from typing import List, Set

from pathlib import Path
from dotenv import load_dotenv
load_dotenv(Path(__file__).resolve().parent / ".env")

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from models import Candle, Symbol
from deriv_client import DerivClient, SYMBOL_MAP, GRANULARITY

app = FastAPI(title="Deriv Proxy")

origins = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "http://localhost:5173,http://localhost:5174,http://127.0.0.1:5173,http://127.0.0.1:5174").split(",") if o.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_clients: Set[WebSocket] = set()


def _make_symbol(name: str) -> Symbol:
    code, label, tick, cat = SYMBOL_MAP[name]
    return Symbol(
        id=name, name=name, displayName=label, category=cat,
        tickSize=tick, tickValue=tick,
    )


async def _broadcast_tick(symbol: str, price: float, epoch: int):
    payload = {"type": "tick", "symbol": symbol, "bid": price, "ask": price, "timestamp": epoch * 1000}
    dead = []
    for ws in list(_clients):
        try:
            await ws.send_json(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _clients.discard(ws)


_deriv = DerivClient(on_tick=lambda s, p, e: asyncio.create_task(_broadcast_tick(s, p, e)))


@app.on_event("startup")
async def _startup():
    await _deriv.start()


@app.on_event("shutdown")
async def _shutdown():
    await _deriv.stop()


@app.get("/health")
async def health():
    return {"status": "ok", "deriv": "connected" if _deriv.connected else "disconnected"}


@app.get("/symbols", response_model=List[Symbol])
async def symbols():
    raw = await _deriv.get_symbols()
    out = []
    for s in raw:
        out.append(Symbol(
            id=s["name"], name=s["name"], displayName=s["displayName"],
            category=s["category"], tickSize=s["tickSize"], tickValue=s["tickValue"],
            contractSize=1.0, marginPercent=1.0, maxLeverage=100,
            commission=0.0, swapLong=0.0, swapShort=0.0,
            tradingHoursStart=None, tradingHoursEnd=None, isActive=True,
        ))
    return out


@app.get("/candles", response_model=List[Candle])
async def candles(symbol: str, timeframe: str, limit: int = 500,
                  fromMs: int = Query(None), toMs: int = Query(None)):
    rows = await _deriv.get_candles(symbol, timeframe, limit, fromMs, toMs)
    return [Candle(**r) for r in rows]


def _tf_from_seconds(seconds: int) -> str:
    mapping = {60: "1m", 300: "5m", 900: "15m", 1800: "30m", 3600: "1h",
               14400: "4h", 86400: "1d", 604800: "1w"}
    return mapping.get(seconds, "1m")


@app.get("/api/price/{symbol}")
async def api_price(symbol: str):
    try:
        t = await _deriv.get_tick(symbol)
        return {"symbol": symbol, "price": t.get("quote"), "bid": t.get("bid"), "ask": t.get("ask"), "epoch": t.get("epoch")}
    except Exception as e:
        return {"symbol": symbol, "price": None, "bid": None, "ask": None, "epoch": None, "error": str(e)}


@app.get("/api/candles/{symbol}")
async def api_candles(symbol: str, timeframe: int = 60, count: int = 50):
    rows = await _deriv.get_candles(symbol, _tf_from_seconds(timeframe), count, None, None)
    return {"symbol": symbol, "candles": rows}


@app.websocket("/ws/prices/{symbol}")
async def price_stream(ws: WebSocket, symbol: str):
    await ws.accept()
    reconnect_attempt = 0
    try:
        while True:
            try:
                async for tick in _deriv.stream_ticks(symbol):
                    try:
                        await ws.send_json({
                            "type": "tick",
                            "symbol": symbol,
                            "bid": tick["bid"],
                            "ask": tick["ask"],
                            "timestamp": tick["epoch"] * 1000,
                        })
                    except Exception:
                        return
                    reconnect_attempt = 0
                await asyncio.sleep(1)
            except Exception:
                delay = min(2 ** reconnect_attempt, 10)
                reconnect_attempt += 1
                await asyncio.sleep(delay)
    finally:
        try:
            await ws.close()
        except Exception:
            pass


@app.websocket("/ws/market")
async def market_ws(ws: WebSocket):
    await ws.accept()
    _clients.add(ws)
    try:
        while True:
            data = await ws.receive_text()
            try:
                msg = json.loads(data)
            except Exception:
                continue
            if msg.get("subscribe"):
                for s in msg["subscribe"]:
                    await _deriv.subscribe(s)
            if msg.get("unsubscribe"):
                for s in msg["unsubscribe"]:
                    await _deriv.unsubscribe(s)
    except WebSocketDisconnect:
        pass
    finally:
        _clients.discard(ws)