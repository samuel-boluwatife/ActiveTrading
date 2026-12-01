import type {
  CandleRequest,
  ConnectionState,
  MarketDataSource,
  MarketEvent,
  ActiveTradingAdapter,
  Quote,
} from "../../src/adapter/types.ts";
import type { Candle, Symbol } from "../../src/services/schemas.ts";

export interface DerivFastApiOptions {
  baseUrl?: string;
  wsUrl?: string;
  symbols?: string[];
  fetchImpl?: typeof fetch;
  webSocketImpl?: typeof WebSocket;
}

const DEFAULT_BASE = "http://localhost:8000";

export function normalizeBase(url: string): string {
  return url.replace(/\/+$/, "");
}

export function buildCandlesUrl(base: string, request: CandleRequest): string {
  const b = normalizeBase(base);
  const params = new URLSearchParams();
  params.set("symbol", request.symbol);
  params.set("timeframe", request.timeframe);
  if (request.limit != null) params.set("limit", String(request.limit));
  if (request.fromMs != null) params.set("fromMs", String(request.fromMs));
  if (request.toMs != null) params.set("toMs", String(request.toMs));
  return `${b}/candles?${params.toString()}`;
}

export function buildSymbolsUrl(base: string): string {
  return `${normalizeBase(base)}/symbols`;
}

export function buildPriceWsUrl(wsBase: string, symbol: string): string {
  return `${normalizeBase(wsBase).replace(/^http/, "ws")}/ws/prices/${encodeURIComponent(symbol)}`;
}

export function createDerivFastApiMarketData(options: DerivFastApiOptions = {}): MarketDataSource {
  const envUrl = (typeof import.meta !== "undefined" && (import.meta as { env?: { VITE_BACKEND_URL?: string } }).env?.VITE_BACKEND_URL) || undefined;
  const base: string = options.baseUrl ?? envUrl ?? DEFAULT_BASE;
  const wsBase: string = options.wsUrl ?? base;
  const doFetch = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  const SocketImpl = options.webSocketImpl ?? globalThis.WebSocket;

  const handlers = new Set<(event: MarketEvent) => void>();
  const stateListeners = new Set<(state: ConnectionState) => void>();
  let socket: WebSocket | null = null;
  let state: ConnectionState = "disconnected";
  let reconnectAttempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let closedByUs = false;
  let currentSymbol: string | null = null;

  const setState = (next: ConnectionState) => {
    if (state === next) return;
    state = next;
    for (const listener of [...stateListeners]) {
      try { listener(next); } catch (err) { console.error("[deriv-fastapi] listener threw", err); }
    }
  };

  const emit = (event: MarketEvent) => {
    for (const handler of [...handlers]) {
      try { handler(event); } catch (err) { console.error("[deriv-fastapi] subscriber threw", err); }
    }
  };

  const open = () => {
    if (!currentSymbol) return;
    if (socket && (socket.readyState === 0 || socket.readyState === 1)) return;
    closedByUs = false;
    setState(reconnectAttempt === 0 ? "connecting" : "reconnecting");
    const url = buildPriceWsUrl(wsBase, currentSymbol);
    socket = new SocketImpl(url);
    socket.onopen = () => {
      reconnectAttempt = 0;
      setState("connected");
    };
    socket.onmessage = (message: MessageEvent) => {
      try {
        const payload = JSON.parse(String(message.data)) as MarketEvent;
        if (payload && payload.type) emit(payload as MarketEvent);
      } catch { /* ignore */ }
    };
    socket.onclose = () => {
      socket = null;
      if (closedByUs) { setState("disconnected"); return; }
      setState("reconnecting");
      const delay = Math.min(30_000, 1_000 * 2 ** reconnectAttempt);
      reconnectAttempt += 1;
      reconnectTimer = setTimeout(open, delay);
    };
    socket.onerror = () => { /* onclose handles */ };
  };

  const closeSocket = () => {
    closedByUs = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectTimer = null;
    socket?.close();
    socket = null;
    setState("disconnected");
  };

  return {
    getSymbols: async () => {
      const res = await doFetch(buildSymbolsUrl(base));
      if (!res.ok) throw new Error(`symbols failed: ${res.status}`);
      return (await res.json()) as Symbol[];
    },
    getCandles: async (request: CandleRequest): Promise<Candle[]> => {
      const res = await doFetch(buildCandlesUrl(base, request));
      if (!res.ok) throw new Error(`candles failed: ${res.status}`);
      return (await res.json()) as Candle[];
    },
    getQuote: async (symbol: string): Promise<Quote | null> => {
      try {
        const res = await doFetch(`${normalizeBase(base)}/api/price/${symbol}`);
        if (!res.ok) return null;
        const d = (await res.json()) as { price?: number; bid?: number; ask?: number; epoch?: number };
        if (d.price == null) return null;
        const bid = d.bid ?? d.price;
        const ask = d.ask ?? d.price;
        const ts = d.epoch != null ? d.epoch * 1000 : Date.now();
        return { symbol, bid, ask, timestamp: ts };
      } catch { return null; }
    },
    subscribe: (handler) => {
      handlers.add(handler);
      return () => { handlers.delete(handler); };
    },
    connect: () => open(),
    disconnect: () => closeSocket(),
    getConnectionState: () => state,
    onConnectionChange: (listener) => {
      stateListeners.add(listener);
      listener(state);
      return () => { stateListeners.delete(listener); };
    },
    setSymbolInterest: (symbols: string[]) => {
      const sym = symbols[0];
      if (!sym) return;
      if (sym === currentSymbol) return;
      currentSymbol = sym;
      closeSocket();
      reconnectAttempt = 0;
      setTimeout(open, 50);
    },
  };
}

export async function createDerivFastApiPaperAdapter(options: DerivFastApiOptions = {}): Promise<ActiveTradingAdapter> {
  const [{ createDemoAdapter }, engine] = await Promise.all([
    import("../../src/adapter/demo.ts"),
    import("../../src/services/demo/engine.ts"),
  ]);
  const marketData = createDerivFastApiMarketData(options);
  const paper = createDemoAdapter();
  marketData.subscribe((event) => {
    if (event.type !== "tick") return;
    engine.mark(event.symbol, (event.bid + event.ask) / 2);
  });
  return {
    name: "deriv-fastapi-paper",
    marketData,
    trading: paper.trading,
    storage: paper.storage,
  };
}
