# Market Data Interface — Unified API Design

This document describes the unified Python interface used by the FinAlly backend to retrieve stock prices, regardless of whether prices come from the Massive API or the built-in simulator.

---

## Design Goals

- Backend code that reads prices never needs to know where they came from
- Switching between simulator and live data is a single environment variable
- Adding a third data source (e.g., a different provider) requires only implementing one abstract class
- The hot path (reading prices in SSE stream, trade execution) is a simple dict lookup

---

## Architecture: Writer/Reader Separation

```
┌─────────────────────────────────────────────────────────────────┐
│  Data Source (Writer)                                           │
│  SimulatorDataSource  OR  MassiveDataSource                     │
│                                                                 │
│  Background asyncio task → writes PriceUpdate to PriceCache    │
└─────────────────────────────────┬───────────────────────────────┘
                                  │
                                  ▼
                         ┌────────────────┐
                         │   PriceCache   │
                         │  (in-memory,   │
                         │  thread-safe)  │
                         └────────┬───────┘
                                  │
              ┌───────────────────┼──────────────────┐
              ▼                   ▼                   ▼
     SSE /api/stream/       Trade execution      Portfolio
         prices              (buy/sell at        valuation
                             current price)
```

All downstream consumers read from the `PriceCache`. They are never coupled to the data source.

---

## Module Layout

```
backend/app/market/
├── __init__.py          # Public re-exports
├── models.py            # PriceUpdate dataclass
├── cache.py             # PriceCache
├── interface.py         # MarketDataSource abstract base class
├── simulator.py         # SimulatorDataSource (+ GBMSimulator core)
├── massive_client.py    # MassiveDataSource
├── factory.py           # create_market_data_source()
├── stream.py            # FastAPI SSE router
└── seed_prices.py       # Starting prices & GBM parameters
```

---

## Core Types

### `PriceUpdate` (`models.py`)

Immutable frozen dataclass — one snapshot of a ticker's price.

```python
@dataclass(frozen=True, slots=True)
class PriceUpdate:
    ticker: str
    price: float
    previous_price: float
    timestamp: float          # Unix seconds

    # Computed properties (not stored):
    @property
    def change(self) -> float: ...           # price - previous_price
    @property
    def change_percent(self) -> float: ...   # % change
    @property
    def direction(self) -> str: ...          # "up" | "down" | "flat"

    def to_dict(self) -> dict: ...           # JSON-serializable
```

`to_dict()` output (used in SSE events and API responses):
```json
{
  "ticker": "AAPL",
  "price": 191.75,
  "previous_price": 191.50,
  "timestamp": 1685018405.932,
  "change": 0.25,
  "change_percent": 0.1306,
  "direction": "up"
}
```

---

### `PriceCache` (`cache.py`)

Thread-safe in-memory store. One singleton per application instance.

```python
class PriceCache:
    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate
    def get(self, ticker: str) -> PriceUpdate | None
    def get_all(self) -> dict[str, PriceUpdate]   # snapshot copy
    def get_price(self, ticker: str) -> float | None
    def remove(self, ticker: str) -> None
    @property
    def version(self) -> int                       # monotonic counter
```

`version` increments on every `update()` call. The SSE stream generator polls `version` to detect changes without holding a lock across sleep intervals.

**Usage from application code:**
```python
cache = PriceCache()

# Read a single price (e.g., in trade execution)
current_price = cache.get_price("AAPL")
if current_price is None:
    raise HTTPException(404, "Ticker not in watchlist")

# Read all prices (e.g., for portfolio valuation)
all_prices = cache.get_all()
for ticker, update in all_prices.items():
    value = positions[ticker].quantity * update.price
```

---

### `MarketDataSource` (`interface.py`)

Abstract base class. Both implementations must satisfy this contract.

```python
class MarketDataSource(ABC):
    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing price updates. Call once on app startup."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel background task. Safe to call multiple times."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Include a new ticker in the next update cycle."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker and remove it from the cache."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers."""
```

**Lifecycle (FastAPI lifespan):**
```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    initial_tickers = get_watchlist_from_db()
    await source.start(initial_tickers)
    app.state.price_cache = cache
    app.state.market_source = source
    yield
    await source.stop()
```

**Watchlist mutations (REST endpoints):**
```python
# POST /api/watchlist
async def add_to_watchlist(ticker: str, source: MarketDataSource):
    db_add_ticker(ticker)
    await source.add_ticker(ticker)

# DELETE /api/watchlist/{ticker}
async def remove_from_watchlist(ticker: str, source: MarketDataSource):
    db_remove_ticker(ticker)
    await source.remove_ticker(ticker)
```

---

## Factory: `create_market_data_source` (`factory.py`)

The single decision point for which implementation to use.

```python
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    else:
        return SimulatorDataSource(price_cache=price_cache)
```

**Environment variables:**
- `MASSIVE_API_KEY` — if set and non-empty, use live Massive API data
- Not set or empty string → use the GBM simulator

No other code in the application inspects `MASSIVE_API_KEY`. All routing is done here.

---

## SSE Stream (`stream.py`)

The streaming endpoint reads from `PriceCache` only — it does not call either data source directly.

```python
def create_stream_router(price_cache: PriceCache) -> APIRouter:
    ...

# GET /api/stream/prices  →  text/event-stream
# Each event payload:
# data: {"AAPL": {PriceUpdate.to_dict()}, "MSFT": {...}, ...}
```

The generator polls `cache.version` every 500ms. When it changes, it snapshots all prices and emits one SSE event containing the full map. The client-side `EventSource` receives this and updates every ticker's display simultaneously.

---

## Public Imports (`__init__.py`)

Application code imports from `app.market` directly:

```python
from app.market import (
    PriceCache,
    PriceUpdate,
    MarketDataSource,
    create_market_data_source,
    create_stream_router,
)
```

---

## Data Flow Summary

```
1. App startup
   └─ create_market_data_source(cache) → source
   └─ await source.start(["AAPL", "GOOGL", ...])

2. Every 500ms (simulator) or 15s (Massive)
   └─ source writes PriceUpdate to PriceCache

3. Every 500ms (SSE generator, per connected client)
   └─ cache.version changed?
      └─ yes → cache.get_all() → JSON → yield SSE event

4. Trade execution (POST /api/portfolio/trade)
   └─ cache.get_price("AAPL") → fill at current price

5. Watchlist mutation (POST/DELETE /api/watchlist)
   └─ await source.add_ticker("TSLA") / source.remove_ticker("NFLX")
   └─ source notifies cache (remove) or seeds it (add)
```

---

## Extending: Adding a Third Data Source

To add a new provider (e.g., Alpaca, IEX Cloud):

1. Create `backend/app/market/alpaca_client.py`
2. Implement all five abstract methods of `MarketDataSource`
3. Add the selection condition to `factory.py`:

```python
alpaca_key = os.environ.get("ALPACA_API_KEY", "").strip()
if alpaca_key:
    return AlpacaDataSource(api_key=alpaca_key, price_cache=price_cache)
```

No other files need to change.
