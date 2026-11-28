from pydantic import BaseModel
from typing import Optional, List


class Candle(BaseModel):
    time: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0


class Symbol(BaseModel):
    id: str
    name: str
    displayName: str
    category: str
    contractSize: float = 1.0
    tickSize: float
    tickValue: float
    marginPercent: float = 1.0
    maxLeverage: int = 100
    commission: float = 0.0
    swapLong: float = 0.0
    swapShort: float = 0.0
    tradingHoursStart: Optional[str] = None
    tradingHoursEnd: Optional[str] = None
    isActive: bool = True


class Quote(BaseModel):
    symbol: str
    bid: float
    ask: float
    timestamp: int


class TickEvent(BaseModel):
    type: str = "tick"
    symbol: str
    bid: float
    ask: float
    timestamp: Optional[int] = None


class CandleEvent(BaseModel):
    type: str = "candle"
    symbol: str
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    timestamp: int
