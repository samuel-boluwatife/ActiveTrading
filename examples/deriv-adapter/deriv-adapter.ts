import type {
  CandleRequest,
  ConnectionState,
  MarketDataSource,
  MarketEvent,
  ActiveTradingAdapter,
  Quote,
  Unsubscribe,
} from "../../src/adapter/types.ts";
import type { Candle, Symbol } from "../../src/services/schemas.ts";

const DEFAULT_ENDPOINT = "wss://ws.derivws.com/websockets/v3";
const FALLBACK_ENDPOINT = "wss://ws.binaryws.com/websockets/v3";

function buildUrl(endpoint: string, appId: number): string {
  const sep = endpoint.includes("?") ? "&" : "?";
  return `${endpoint}${sep}app_id=${appId}`;
}

export const GRANULARITY: Record<string, number> = {
  "1m": 60,
  "5m": 300,
  "15m": 900,
  "30m": 1800,
  "1h": 3600,
  "4h": 14400,
  "1d": 86400,
  "1w": 604800,
};

const SYMBOL_MAP: Record<string, { code: string; label: string; tickSize: number; category: string }> = {
  V10USD: { code: "R_10", label: "Volatility 10 Index", tickSize: 0.001, category: "SYNTHETIC" },
  V25USD: { code: "R_25", label: "Volatility 25 Index", tickSize: 0.001, category: "SYNTHETIC" },
  V50USD: { code: "R_50", label: "Volatility 50 Index", tickSize: 0.001, category: "SYNTHETIC" },
  V75USD: { code: "R_75", label: "Volatility 75 Index", tickSize: 0.001, category: "SYNTHETIC" },
  V100USD: { code: "R_100", label: "Volatility 100 Index", tickSize: 0.001, category: "SYNTHETIC" },
  J10USD: { code: "1HZ10V", label: "Jump 10 Index", tickSize: 0.001, category: "SYNTHETIC" },
  J25USD: { code: "1HZ25V", label: "Jump 25 Index", tickSize: 0.001, category: "SYNTHETIC" },
  J50USD: { code: "1HZ50V", label: "Jump 50 Index", tickSize: 0.001, category: "SYNTHETIC" },
  J75USD: { code: "1HZ75V", label: "Jump 75 Index", tickSize: 0.001, category: "SYNTHETIC" },
  J100USD: { code: "1HZ100V", label: "Jump 100 Index", tickSize: 0.001, category: "SYNTHETIC" },
  XAUUSD: { code: "frxXAUUSD", label: "Gold", tickSize: 0.01, category: "COMMODITY" },
  XAGUSD: { code: "frxXAGUSD", label: "Silver", tickSize: 0.001, category: "COMMODITY" },
  EURUSD: { code: "frxEURUSD", label: "Euro / US Dollar", tickSize: 0.00001, category: "FOREX" },
  GBPUSD: { code: "frxGBPUSD", label: "British Pound / US Dollar", tickSize: 0.00001, category: "FOREX" },
  USDJPY: { code: "frxUSDJPY", label: "US Dollar / Japanese Yen", tickSize: 0.001, category: "FOREX" },
};

const CODE_TO_SYMBOL = new Map(
  Object.entries(SYMBOL_MAP).map(([sym, { code }]) => [code, sym]),
);

export function toDerivCode(symbol: string): string | null {
  return SYMBOL_MAP[symbol]?.code ?? null;
}

export function fromDerivCode(code: string): string | null {
  return CODE_TO_SYMBOL.get(code) ?? null;
}

export interface DerivCandle {
  epoch: number;
  open: number | string;
  high: number | string;
  low: number | string;
  close: number | string;
}

export function derivCandleToCandle(c: DerivCandle): Candle {
  return {
    time: Math.floor(Number(c.epoch)),
    open: Number(c.open),
    high: Number(c.high),
    low: Number(c.low),
    close: Number(c.close),
    volume: 0,
  };
}

export interface DerivTick {
  epoch: number;
  quote: number | string;
}

export function derivTickToQuote(tick: DerivTick, symbol: string): Quote {
  const price = Number(tick.quote);
  return { symbol, bid: price, ask: price, timestamp: Math.floor(Number(tick.epoch)) * 1000 };
}

export interface DerivHistoryRequest {
  ticks_history: string;
  adjust_start_time: 1;
  count: number;
  end: number | "latest";
  start?: number;
  granularity: number;
  style: "candles";
  subscribe?: 0;
}

export function buildHistoryRequest(request: CandleRequest): DerivHistoryRequest | null {
  const code = toDerivCode(request.symbol);
  if (!code) return null;
  const granularity = GRANULARITY[request.timeframe];
  if (!granularity) return null;
  const count = Math.min(1000, Math.max(1, Math.floor(request.limit ?? 500)));
  const req: DerivHistoryRequest = {
    ticks_history: code,
    adjust_start_time: 1,
    count,
    end: "latest",
    granularity,
    style: "candles",
    subscribe: 0,
  };
  if (request.toMs != null) {
    req.end = Math.floor(request.toMs / 1000) - 1;
    if (req.end < 1) req.end = 1;
  }
  if (request.fromMs != null) {
    req.start = Math.floor(request.fromMs / 1000);
  }
  return req;
}

export interface DerivOptions {
  appId?: number;
  endpoint?: string;
  fallbackEndpoint?: string;
  symbols?: string[];
  webSocketImpl?: typeof WebSocket;
}

export function createDerivMarketData(options: DerivOptions = {}): MarketDataSource {
  const appId = options.appId ?? 1089;
  const primaryEndpoint = options.endpoint ?? DEFAULT_ENDPOINT;
  const fallbackEndpoint = options.fallbackEndpoint ?? FALLBACK_ENDPOINT;
  const names = options.symbols?.filter((s) => s in SYMBOL_MAP) ?? Object.keys(SYMBOL_MAP);
  const SocketImpl = options.webSocketImpl ?? globalThis.WebSocket;

  const handlers = new Set<(event: MarketEvent) => void>();
  const stateListeners = new Set<(state: ConnectionState) => void>();
  let socket: WebSocket | null = null;
  let state: ConnectionState = "disconnected";
  let reconnectAttempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let closedByUs = false;
  let opening = false;
  let reqCounter = 0;
  let usedFallback = false;
  let lastError: string | null = null;
  const pending = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void; timer: ReturnType<typeof setTimeout> }>();

  const setState = (next: ConnectionState) => {
    if (state === next) return;
    state = next;
    for (const listener of [...stateListeners]) {
      try {
        listener(next);
      } catch (err) {
        console.error("[deriv] connection listener threw", err);
      }
    }
  };

  const emit = (event: MarketEvent) => {
    for (const handler of [...handlers]) {
      try {
        handler(event);
      } catch (err) {
        console.error("[deriv] subscriber threw", err);
      }
    }
  };

  const send = (payload: Record<string, unknown>): Promise<unknown> => {
    return new Promise((resolve, reject) => {
      if (!socket || socket.readyState !== 1) {
        reject(new Error("Deriv socket not connected"));
        return;
      }
      const req_id = ++reqCounter;
      const timer = setTimeout(() => {
        pending.delete(req_id);
        reject(new Error("Deriv request timed out"));
      }, 15_000);
      pending.set(req_id, { resolve, reject, timer });
      socket.send(JSON.stringify({ ...payload, req_id }));
    });
  };

  const open = () => {
    if (opening) return;
    if (socket && (socket.readyState === 0 || socket.readyState === 1)) return;
    opening = true;
    closedByUs = false;
    setState(reconnectAttempt === 0 ? "connecting" : "reconnecting");

    const endpoint = usedFallback ? fallbackEndpoint : primaryEndpoint;
    const url = buildUrl(endpoint, appId);
    console.warn("[deriv] connecting to", url);
    socket = new SocketImpl(url);

    socket.onopen = () => {
      opening = false;
      reconnectAttempt = 0;
      lastError = null;
      setState("connected");
      for (const name of names) {
        const code = toDerivCode(name);
        if (!code) continue;
        socket?.send(JSON.stringify({ ticks: code, subscribe: 1 }));
      }
    };

    socket.onmessage = (message: MessageEvent) => {
      try {
        const payload = JSON.parse(String(message.data)) as Record<string, unknown>;
        const reqId = payload.req_id as number | undefined;
        if (reqId != null && pending.has(reqId)) {
          const entry = pending.get(reqId)!;
          pending.delete(reqId);
          clearTimeout(entry.timer);
          if (payload.error) {
            const msg = String((payload.error as { message?: string }).message ?? "Deriv error");
            lastError = msg;
            entry.reject(new Error(`Deriv: ${msg}`));
          } else {
            entry.resolve(payload);
          }
          return;
        }
        if (payload.msg_type === "tick" && payload.tick) {
          const tick = payload.tick as { symbol?: string; epoch?: number; quote?: number | string };
          const symbol = tick.symbol ? fromDerivCode(tick.symbol) : null;
          if (!symbol) return;
          const price = Number(tick.quote);
          if (!Number.isFinite(price)) return;
          emit({
            type: "tick",
            symbol,
            bid: price,
            ask: price,
            timestamp: tick.epoch != null ? Number(tick.epoch) * 1000 : Date.now(),
          });
        }
        if (payload.msg_type === "error" && payload.error) {
          lastError = String((payload.error as { message?: string }).message ?? "Deriv error");
          console.error("[deriv] server error:", lastError);
        }
      } catch {
        // ignore malformed
      }
    };

    socket.onclose = (ev: CloseEvent) => {
      opening = false;
      const code = ev?.code;
      const reason = ev?.reason || "(no reason)";
      console.warn(`[deriv] socket closed: code=${code} reason=${reason}`);
      lastError = `socket closed (code ${code}: ${reason})`;
      socket = null;
      if (closedByUs) {
        setState("disconnected");
        return;
      }
      // Try fallback endpoint once on first failure.
      if (!usedFallback && reconnectAttempt === 0) {
        usedFallback = true;
        console.warn("[deriv] switching to fallback endpoint", fallbackEndpoint);
        setState("reconnecting");
        reconnectTimer = setTimeout(open, 250);
        return;
      }
      setState("reconnecting");
      const delay = Math.min(30_000, 1_000 * 2 ** reconnectAttempt);
      reconnectAttempt += 1;
      reconnectTimer = setTimeout(open, delay);
    };

    socket.onerror = (ev: Event) => {
      console.error("[deriv] socket error", ev);
    };
  };

  return {
    getSymbols: () =>
      Promise.resolve(
        names.map((name) => {
          const spec = SYMBOL_MAP[name]!;
          return {
            id: name,
            name,
            displayName: spec.label,
            category: spec.category,
            contractSize: 1,
            tickSize: spec.tickSize,
            tickValue: spec.tickSize,
            marginPercent: 1,
            maxLeverage: 100,
            commission: 0,
            swapLong: 0,
            swapShort: 0,
            tradingHoursStart: null,
            tradingHoursEnd: null,
            isActive: true,
          } as Symbol;
        }),
      ),

    getCandles: async (request: CandleRequest): Promise<Candle[]> => {
      const payload = buildHistoryRequest(request);
      if (!payload) return [];
      const response = (await send(payload as unknown as Record<string, unknown>)) as {
        candles?: DerivCandle[];
        error?: { message?: string };
      };
      if (response.error) {
        throw new Error(`Deriv candles failed: ${response.error.message ?? "unknown error"}`);
      }
      const rows = response.candles;
      if (!Array.isArray(rows)) return [];
      return rows.map(derivCandleToCandle).filter((c) => Number.isFinite(c.close));
    },

    getQuote: async (symbol: string): Promise<Quote | null> => {
      const code = toDerivCode(symbol);
      if (!code) return null;
      try {
        const response = (await send({ ticks_history: code, adjust_start_time: 1, count: 1, end: "latest", style: "ticks" })) as {
          history?: { prices?: (number | string)[]; times?: number[] };
        };
        const prices = response.history?.prices;
        const times = response.history?.times;
        if (!prices || prices.length === 0) return null;
        const price = Number(prices[prices.length - 1]);
        if (!Number.isFinite(price)) return null;
        const ts = times && times.length ? Number(times[times.length - 1]) * 1000 : Date.now();
        return { symbol, bid: price, ask: price, timestamp: ts };
      } catch {
        return null;
      }
    },

    subscribe: (handler: (event: MarketEvent) => void): Unsubscribe => {
      handlers.add(handler);
      return () => {
        handlers.delete(handler);
      };
    },

    connect: () => open(),

    disconnect: () => {
      opening = false;
      closedByUs = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      reconnectTimer = null;
      for (const [, entry] of pending) {
        clearTimeout(entry.timer);
        entry.reject(new Error("Deriv disconnected"));
      }
      pending.clear();
      if (socket && (socket.readyState === 0 || socket.readyState === 1)) {
        try { socket.close(); } catch { /* ignore */ }
      }
      socket = null;
      setState("disconnected");
    },

    getConnectionState: () => state,

    onConnectionChange: (listener) => {
      stateListeners.add(listener);
      listener(state);
      return () => {
        stateListeners.delete(listener);
      };
    },
  };
}

export async function createDerivPaperAdapter(options: DerivOptions = {}): Promise<ActiveTradingAdapter> {
  const [{ createDemoAdapter }, engine] = await Promise.all([
    import("../../src/adapter/demo.ts"),
    import("../../src/services/demo/engine.ts"),
  ]);

  const marketData = createDerivMarketData(options);
  const paper = createDemoAdapter();

  marketData.subscribe((event) => {
    if (event.type !== "tick") return;
    engine.mark(event.symbol, (event.bid + event.ask) / 2);
  });

  return {
    name: "deriv-paper",
    marketData,
    trading: paper.trading,
    storage: paper.storage,
  };
}
