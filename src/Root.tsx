import { useEffect, useState } from "react";
import { createDemoAdapter } from "./adapter/demo.ts";
import { ActiveTradingProvider } from "./adapter/provider.tsx";
import type { ActiveTradingAdapter } from "./adapter/types.ts";
import { Terminal } from "./terminal/Terminal.tsx";

/**
 * The hosted demo's root.
 *
 * Deliberately what an integrator would write: install an adapter, render the
 * terminal. Everything else — query cache, market-data stream, notifications,
 * error boundary — comes from `<ActiveTradingProvider>`.
 *
 * `VITE_ADAPTER=binance npm run dev` swaps in the live-market-data example from
 * examples/binance-adapter, loaded lazily so none of its code reaches the
 * default bundle.
 */

const wantsBinance = import.meta.env.VITE_ADAPTER === "binance";
const wantsDeriv = import.meta.env.VITE_ADAPTER === "deriv";
const wantsDerivFastApi = import.meta.env.VITE_ADAPTER === "deriv-fastapi";

export function Root() {
  const [adapter, setAdapter] = useState<ActiveTradingAdapter | null>(() =>
    wantsBinance || wantsDeriv || wantsDerivFastApi ? null : createDemoAdapter(),
  );

  useEffect(() => {
    if (wantsBinance) {
      import("../examples/binance-adapter/binance-adapter.ts")
        .then(({ createBinancePaperAdapter }) => createBinancePaperAdapter())
        .then(setAdapter)
        .catch((err: unknown) => {
          console.error("[activetrading] failed to load the Binance adapter; using the demo", err);
          setAdapter(createDemoAdapter());
        });
      return;
    }
    if (wantsDeriv) {
      import("../examples/deriv-adapter/deriv-adapter.ts")
        .then(({ createDerivPaperAdapter }) => createDerivPaperAdapter())
        .then(setAdapter)
        .catch((err: unknown) => {
          console.error("[activetrading] failed to load the Deriv adapter; using the demo", err);
          setAdapter(createDemoAdapter());
        });
      return;
    }
    if (wantsDerivFastApi) {
      import("../examples/deriv-fastapi-adapter/deriv-fastapi-adapter.ts")
        .then(({ createDerivFastApiPaperAdapter }) => createDerivFastApiPaperAdapter())
        .then(setAdapter)
        .catch((err: unknown) => {
          console.error("[activetrading] failed to load the Deriv FastAPI adapter; using the demo", err);
          setAdapter(createDemoAdapter());
        });
    }
  }, []);

  if (!adapter) return null;
  return (
    <ActiveTradingProvider adapter={adapter}>
      <Terminal />
    </ActiveTradingProvider>
  );
}
