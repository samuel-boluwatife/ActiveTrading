# Deriv FastAPI Proxy Adapter

Browser adapter that talks to a FastAPI backend proxying Deriv market data.
Use when the browser cannot reach Deriv's WSS directly.

## Run (backend first)

```bash
cd backend/deriv_proxy
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

## Run frontend

```powershell
$env:VITE_ADAPTER="deriv-fastapi"; $env:VITE_BACKEND_URL="http://localhost:8000"; npm run dev
```

Backend must run on a host/network that can reach `wss://ws.derivws.com`.