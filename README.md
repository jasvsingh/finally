# FinAlly — AI Trading Workstation

A visually stunning, AI-powered trading workstation that streams live market data, lets users trade a simulated portfolio, and integrates an LLM chat assistant that can analyze positions and execute trades on your behalf. Looks and feels like a Bloomberg terminal with an AI copilot.

> Built as a capstone project for an agentic AI coding course — assembled entirely by orchestrated AI coding agents.

## Features

- **Live price streaming** — prices flash green/red on tick via SSE
- **Simulated portfolio** — start with $10,000 virtual cash, buy/sell at market price instantly
- **Portfolio heatmap** — treemap sized by weight, colored by P&L
- **P&L chart** — total portfolio value over time
- **AI chat assistant** — ask about your portfolio, get analysis, have the AI execute trades and manage your watchlist via natural language
- **Dual market data** — built-in simulator (default) or live data via Massive/Polygon.io API

## Quickstart

```bash
# Copy and fill in your API key
cp .env.example .env

# macOS/Linux
./scripts/start_mac.sh

# Windows
./scripts/start_windows.ps1
```

Then open [http://localhost:8000](http://localhost:8000).

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `OPENROUTER_API_KEY` | Yes | OpenRouter key for LLM chat |
| `MASSIVE_API_KEY` | No | Polygon.io key for live market data (uses simulator if omitted) |
| `LLM_MODEL` | No | Override LLM model (default: `openrouter/openai/gpt-oss-120b`) |
| `LLM_MOCK` | No | Set `true` for deterministic mock responses (testing) |

## Architecture

Single Docker container, single port (`8000`):

- **Frontend**: Next.js (TypeScript), static export served by FastAPI
- **Backend**: FastAPI + Python (`uv`), SSE streaming, SQLite database
- **AI**: LiteLLM → OpenRouter (Cerebras for fast inference), structured outputs
- **Charts**: TradingView Lightweight Charts

## Development

```bash
# Backend
cd backend
uv sync
uv run uvicorn app.main:app --reload

# Frontend
cd frontend
npm install
npm run dev
```

## Testing

```bash
# Backend unit tests
cd backend && uv run pytest

# E2E tests (requires Docker)
cd test && docker compose -f docker-compose.test.yml up
```

## License

MIT
