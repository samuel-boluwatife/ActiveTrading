# Deriv adapter

A live market-data adapter for [Deriv](https://deriv.com)'s public WebSocket API,
mirroring the Binance adapter. No API key required for public market data.

## Run it

```bash
VITE_ADAPTER=deriv npm run dev
```

## Symbols

Synthetics (Volatility & Jump indices), commodities (Gold/Silver) and forex
(EURUSD, GBPUSD, USDJPY). See `SYMBOL_MAP` in `deriv-adapter.ts`.

## Notes

- Market data is live. Trading is the bundled paper engine, so you can trade Deriv
  prices risk-free.
- Deriv ticks carry a single quote (no bid/ask); the adapter uses it for both.
- Candles come from `ticks_history` with `style: "candles"`.
- Uses Deriv public app_id `1089` by default. Pass your own via
  `createDerivPaperAdapter({ appId: <integer> })`.
- **Important:** `appId` must be an **integer** (e.g. `1089`), obtained from
  https://developers.deriv.com. The string token Deriv gives you (e.g.
  `355lFWlXHHaaYmCSYZnE4`) is an **API token** used for account/trading auth and
  is not needed for this adapter — market data is public.
- Troubleshooting: if the connection stays disconnected, check the browser
  console for the close code/reason. The adapter automatically retries on
  `ws.binaryws.com` after the first failure. Some networks block Deriv's WSS
  endpoints; a VPN or a registered app_id usually resolves it.
