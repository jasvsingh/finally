# Market Data Backend — Implementation Design

Complete, implementation-ready design for the FinAlly market data subsystem. Every file under `backend/app/market/` is fully specified here with working code snippets.

---

## Table of Contents

1. [Overview & Architecture](#1-overview--architecture)
2. [File Structure](#2-file-structure)
3. [Data Model — `models.py`](#3-data-model--modelspy)
4. [Price Cache — `cache.py`](#4-price-cache--cachepy)
5. [Abstract Interface — `interface.py`](#5-abstract-interface--interfacepy)
6. [Seed Prices & Parameters — `seed_prices.py`](#6-seed-prices--parameters--seed_pricespy)
7. [GBM Simulator — `simulator.py`](#7-gbm-simulator--simulatorpy)
8. [Massive API Client — `massive_client.py`](#8-massive-api-client--massive_clientpy)
9. [Factory — `factory.py`](#9-factory--factorypy)
10. [SSE Streaming Endpoint — `stream.py`](#10-sse-streaming-endpoint--streampy)
11. [Package Exports — `__init__.py`](#11-package-exports--initpy)
12. [FastAPI Lifecycle Integration](#12-fastapi-lifecycle-integration)
13. [Watchlist Coordination](#13-watchlist-coordination)
14. [Testing Strategy](#14-testing-strategy)
15. [Error Handling & Edge Cases](#15-error-handling--edge-cases)
16. [Configuration Reference](#16-configuration-reference)

---

## 1. Overview & Architecture

### Writer/Reader Separation

All downstream consumers (SSE streaming, trade execution, portfolio valuation) read exclusively from a shared `PriceCache`. Data sources write to it on their own schedule. Nothing outside the `market/` package ever calls a data source directly.

```
┌─────────────────────────────────────────────────────────────────┐
│  Data Source (one of two, selected by env var)                  │
│                                                                 │
│  SimulatorDataSource        MassiveDataSource                   │
│  └─ GBMSimulator.step()     └─ REST poll every 15s             │
│     every 500ms                (asyncio.to_thread)              │
│                   │                    │                        │
└───────────────────┼────────────────────┼────────────────────────┘
                    └────────┬───────────┘
                             ▼
                    ┌────────────────┐
                    │   PriceCache   │
                    │  (thread-safe) │
                    └───────┬────────┘
                            │
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
   GET /api/stream/   Trade execution    Portfolio
       prices         (buy/sell at       valuation
       (SSE)          current price)
```

### Selection Logic

```
MASSIVE_API_KEY set and non-empty  →  MassiveDataSource (real market data)
otherwise                          →  SimulatorDataSource (GBM simulation)
```

One environment variable, decided once at startup by `factory.py`. No other file checks `MASSIVE_API_KEY`.

---

## 2. File Structure

```
backend/app/market/
├── __init__.py          Re-exports: PriceUpdate, PriceCache, MarketDataSource,
│                        create_market_data_source, create_stream_router
├── models.py            PriceUpdate frozen dataclass
├── cache.py             PriceCache — thread-safe in-memory price store
├── interface.py         MarketDataSource abstract base class
├── seed_prices.py       SEED_PRICES, TICKER_PARAMS, CORRELATION_GROUPS
├── simulator.py         GBMSimulator (math engine) + SimulatorDataSource (async wrapper)
├── massive_client.py    MassiveDataSource — Polygon.io REST polling
├── factory.py           create_market_data_source() — the single selection point
└── stream.py            FastAPI SSE router for /api/stream/prices
```

Each file has one responsibility. The rest of the backend imports from `app.market` only — never from submodules.

---

## 3. Data Model — `models.py`

`PriceUpdate` is the only data type that crosses the market-data boundary. Every consumer — SSE, trade execution, watchlist response — works with this type.

```python
# backend/app/market/models.py
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of a single ticker's price at a point in time."""

    ticker: str
    price: float
    previous_price: float
    timestamp: float = field(default_factory=time.time)  # Unix seconds

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        if self.price > self.previous_price:
            return "up"
        elif self.price < self.previous_price:
            return "down"
        return "flat"

    def to_dict(self) -> dict:
        """JSON-serializable dict. Used in SSE payloads and REST responses."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
        }
```

`to_dict()` output (what the frontend receives per ticker):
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

**Design notes:**
- `frozen=True` — immutable value object, safe to share across async tasks without copying
- `slots=True` — minor memory savings; many of these are created per second
- Computed properties (`change`, `direction`, `change_percent`) can never be inconsistent with `price` / `previous_price`

---

## 4. Price Cache — `cache.py`

The central hub. Data sources write; everything else reads. Must be thread-safe because the Massive client runs in `asyncio.to_thread()` (a real OS thread).

```python
# backend/app/market/cache.py
from __future__ import annotations

import time
from threading import Lock

from .models import PriceUpdate


class PriceCache:
    """Thread-safe in-memory store of the latest price per ticker.

    Uses threading.Lock (not asyncio.Lock) because the Massive REST client
    runs in asyncio.to_thread(), which uses a real OS thread.
    """

    def __init__(self) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._lock = Lock()
        self._version: int = 0

    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate:
        """Record a new price. Returns the created PriceUpdate.

        On the first update for a ticker, previous_price == price (direction='flat').
        """
        with self._lock:
            ts = timestamp or time.time()
            prev = self._prices.get(ticker)
            previous_price = prev.price if prev else price
            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=round(previous_price, 2),
                timestamp=ts,
            )
            self._prices[ticker] = update
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_all(self) -> dict[str, PriceUpdate]:
        """Snapshot copy of all current prices."""
        with self._lock:
            return dict(self._prices)

    def get_price(self, ticker: str) -> float | None:
        """Convenience: return just the price float, or None."""
        update = self.get(ticker)
        return update.price if update else None

    def remove(self, ticker: str) -> None:
        with self._lock:
            self._prices.pop(ticker, None)

    @property
    def version(self) -> int:
        """Monotonically increasing counter. Increments on every update() call.

        The SSE generator polls this to detect changes without holding
        the lock across sleep intervals.
        """
        return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: str) -> bool:
        with self._lock:
            return ticker in self._prices
```

**Why `version`?**

The SSE loop polls every 500ms. Without a version counter it would serialize and re-send all prices on every tick even when nothing changed (Massive only updates every 15s). The version check short-circuits the loop:

```python
last_version = -1
while True:
    if price_cache.version != last_version:
        last_version = price_cache.version
        yield format_sse(price_cache.get_all())
    await asyncio.sleep(0.5)
```

---

## 5. Abstract Interface — `interface.py`

Both data sources implement this contract. Downstream code never calls a data source directly — it reads from the cache.

```python
# backend/app/market/interface.py
from __future__ import annotations

from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Contract for market data providers.

    Lifecycle:
        source = create_market_data_source(cache)
        await source.start(["AAPL", "GOOGL", ...])
        # ... app runs; watchlist changes arrive ...
        await source.add_ticker("TSLA")
        await source.remove_ticker("GOOGL")
        # ... shutdown ...
        await source.stop()
    """

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing price updates. Call once on app startup."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel background task and release resources. Safe to call multiple times."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Include a new ticker in the next update cycle. No-op if already present."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker; also removes it from the cache."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers."""
```

**Why a push model (source → cache → readers)?**

The source writes to the cache on its own schedule. Readers (SSE, trade execution) read from the cache on their own schedule. The two are fully decoupled: the simulator ticks at 500ms, Massive polls at 15s, but SSE always reads at a steady 500ms cadence without knowing which source is active.

---

## 6. Seed Prices & Parameters — `seed_prices.py`

Constants only — no logic, no imports. Shared by the simulator (initial prices, GBM params) and used as a fallback by the Massive client before the first successful poll.

```python
# backend/app/market/seed_prices.py

# Realistic starting prices for the default watchlist
SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00,
    "GOOGL": 175.00,
    "MSFT": 420.00,
    "AMZN": 185.00,
    "TSLA": 250.00,
    "NVDA": 800.00,
    "META": 500.00,
    "JPM": 195.00,
    "V":    280.00,
    "NFLX": 600.00,
}

# Per-ticker GBM parameters
# sigma: annualized volatility (0.22 = 22%/year)
# mu: annualized drift / expected return (0.05 = 5%/year)
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL":  {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT":  {"sigma": 0.20, "mu": 0.05},
    "AMZN":  {"sigma": 0.28, "mu": 0.05},
    "TSLA":  {"sigma": 0.50, "mu": 0.03},  # High volatility
    "NVDA":  {"sigma": 0.40, "mu": 0.08},  # High vol + strong drift
    "META":  {"sigma": 0.30, "mu": 0.05},
    "JPM":   {"sigma": 0.18, "mu": 0.04},  # Low vol (bank)
    "V":     {"sigma": 0.17, "mu": 0.04},  # Low vol (payments)
    "NFLX":  {"sigma": 0.35, "mu": 0.05},
}

# Fallback for dynamically added tickers
DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Sector groupings for Cholesky correlation matrix
CORRELATION_GROUPS: dict[str, set[str]] = {
    "tech":    {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

# Pairwise correlation coefficients
INTRA_TECH_CORR    = 0.6   # Tech stocks move together
INTRA_FINANCE_CORR = 0.5   # Finance stocks move together
CROSS_GROUP_CORR   = 0.3   # Between sectors / weak market-wide
TSLA_CORR          = 0.3   # TSLA does its own thing
DEFAULT_CORR       = 0.3   # Unknown / dynamically added tickers
```

Tickers not in `SEED_PRICES` start at `random.uniform(50.0, 300.0)`. Tickers not in `TICKER_PARAMS` use `DEFAULT_PARAMS`.

---

## 7. GBM Simulator — `simulator.py`

Two classes with a clear separation:
- `GBMSimulator` — pure math engine, no I/O, no asyncio
- `SimulatorDataSource` — async wrapper that drives the loop and writes to the cache

### Mathematical Model

**Geometric Brownian Motion (GBM):**
```
S(t+dt) = S(t) · exp((μ - σ²/2)·dt + σ·√dt·Z)
```

| Symbol | Meaning |
|--------|---------|
| `S(t)` | Current price |
| `μ` (mu) | Annualized drift (expected return), e.g. 0.05 = 5%/year |
| `σ` (sigma) | Annualized volatility, e.g. 0.22 = 22%/year |
| `dt` | Time step as fraction of a trading year |
| `Z` | Standard normal random variable (correlated across tickers) |

**Why `(μ - σ²/2)`?**  
Itô's lemma correction. Without it, the expected price drifts faster than intended due to log-normal skew. With it, `E[S(t+dt)] = S(t)·exp(μ·dt)` as intended.

**Time step:**
```python
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600   # 5,896,800 seconds
DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR    # ~8.48e-8
```

At this tiny `dt`, each 500ms tick produces sub-cent moves that accumulate naturally over simulated time.

**Correlated moves via Cholesky decomposition:**
```
1. Build n×n correlation matrix Σ (sector-based pairwise correlations)
2. Compute Cholesky factor L such that L·Lᵀ = Σ
3. Each tick: z_independent = N(0,1)^n
4.            z_correlated  = L · z_independent
5. Use z_correlated[i] as the Z for ticker i in GBM
```

### Full Implementation

```python
# backend/app/market/simulator.py
from __future__ import annotations

import asyncio
import logging
import math
import random

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import (
    CORRELATION_GROUPS,
    CROSS_GROUP_CORR,
    DEFAULT_CORR,
    DEFAULT_PARAMS,
    INTRA_FINANCE_CORR,
    INTRA_TECH_CORR,
    SEED_PRICES,
    TICKER_PARAMS,
    TSLA_CORR,
)

logger = logging.getLogger(__name__)


class GBMSimulator:
    """Geometric Brownian Motion simulator. Pure math — no I/O, no asyncio.

    step() is the hot path: one np.random call + matrix multiply + n scalar
    exponentials. Well under 1ms for n < 50 tickers.
    """

    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR   # ~8.48e-8

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
    ) -> None:
        self._dt = dt
        self._event_prob = event_probability
        self._tickers: list[str] = []
        self._prices: dict[str, float] = {}
        self._params: dict[str, dict[str, float]] = {}
        self._cholesky: np.ndarray | None = None

        for ticker in tickers:
            self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    def step(self) -> dict[str, float]:
        """Advance all tickers by one time step. Returns {ticker: new_price}."""
        n = len(self._tickers)
        if n == 0:
            return {}

        z_independent = np.random.standard_normal(n)
        z_correlated = (self._cholesky @ z_independent) if self._cholesky is not None else z_independent

        result: dict[str, float] = {}
        for i, ticker in enumerate(self._tickers):
            mu = self._params[ticker]["mu"]
            sigma = self._params[ticker]["sigma"]

            drift = (mu - 0.5 * sigma ** 2) * self._dt
            diffusion = sigma * math.sqrt(self._dt) * z_correlated[i]
            self._prices[ticker] *= math.exp(drift + diffusion)

            # Random event: 0.1% chance per ticker per tick (~1 event / 50s with 10 tickers)
            if random.random() < self._event_prob:
                shock = random.uniform(0.02, 0.05) * random.choice([-1, 1])
                self._prices[ticker] *= 1 + shock
                logger.debug("Event on %s: %.1f%%", ticker, shock * 100)

            result[ticker] = round(self._prices[ticker], 2)

        return result

    def add_ticker(self, ticker: str) -> None:
        """Add ticker to simulation; rebuilds correlation matrix. O(n²)."""
        if ticker in self._prices:
            return
        self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    def remove_ticker(self, ticker: str) -> None:
        """Remove ticker from simulation; rebuilds correlation matrix. O(n²)."""
        if ticker not in self._prices:
            return
        self._tickers.remove(ticker)
        del self._prices[ticker]
        del self._params[ticker]
        self._rebuild_cholesky()

    def get_price(self, ticker: str) -> float | None:
        return self._prices.get(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    def _add_ticker_internal(self, ticker: str) -> None:
        if ticker in self._prices:
            return
        self._tickers.append(ticker)
        self._prices[ticker] = SEED_PRICES.get(ticker, random.uniform(50.0, 300.0))
        self._params[ticker] = dict(TICKER_PARAMS.get(ticker, DEFAULT_PARAMS))

    def _rebuild_cholesky(self) -> None:
        """Rebuild Cholesky decomposition of the correlation matrix."""
        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None
            return
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                rho = self._pairwise_correlation(self._tickers[i], self._tickers[j])
                corr[i, j] = rho
                corr[j, i] = rho
        self._cholesky = np.linalg.cholesky(corr)

    @staticmethod
    def _pairwise_correlation(t1: str, t2: str) -> float:
        tech = CORRELATION_GROUPS["tech"]
        finance = CORRELATION_GROUPS["finance"]
        if t1 == "TSLA" or t2 == "TSLA":
            return TSLA_CORR
        if t1 in tech and t2 in tech:
            return INTRA_TECH_CORR
        if t1 in finance and t2 in finance:
            return INTRA_FINANCE_CORR
        return CROSS_GROUP_CORR


class SimulatorDataSource(MarketDataSource):
    """MarketDataSource backed by GBMSimulator.

    Runs a background asyncio task that calls GBMSimulator.step() every
    `update_interval` seconds and writes results to PriceCache.
    """

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    async def start(self, tickers: list[str]) -> None:
        self._sim = GBMSimulator(tickers=tickers, event_probability=self._event_prob)
        # Seed cache with initial prices so SSE has data on first client connection
        for ticker in tickers:
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")
        logger.info("Simulator started with %d tickers", len(tickers))

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Simulator stopped")

    async def add_ticker(self, ticker: str) -> None:
        if self._sim:
            self._sim.add_ticker(ticker)
            price = self._sim.get_price(ticker)
            if price is not None:
                self._cache.update(ticker=ticker, price=price)
            logger.info("Simulator: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        if self._sim:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)
        logger.info("Simulator: removed %s", ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    async def _run_loop(self) -> None:
        while True:
            try:
                if self._sim:
                    for ticker, price in self._sim.step().items():
                        self._cache.update(ticker=ticker, price=price)
            except Exception:
                logger.exception("Simulator step failed")
            await asyncio.sleep(self._interval)
```

**Background task lifecycle:**
```
start(tickers)
    ├── create GBMSimulator(tickers)
    ├── seed PriceCache with initial prices  ← SSE has data immediately
    └── create asyncio.Task(_run_loop, name="simulator-loop")

_run_loop()
    └── while True:
            prices = sim.step()
            for ticker, price in prices: cache.update(ticker, price)
            await asyncio.sleep(0.5)

stop()
    └── task.cancel() → await task (absorbs CancelledError)
```

---

## 8. Massive API Client — `massive_client.py`

Polls the Massive (Polygon.io) multi-ticker snapshot endpoint. The synchronous Massive `RESTClient` runs in `asyncio.to_thread()` to avoid blocking the event loop.

### API Endpoint Used

```
GET https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers
    ?tickers=AAPL,MSFT,GOOGL,...
    &apiKey=YOUR_KEY
```

One request per poll cycle — all watchlist tickers batched together. At the free tier's 5 req/min limit, polling every 15 seconds uses ≤4 req/min.

### Full Implementation

```python
# backend/app/market/massive_client.py
from __future__ import annotations

import asyncio
import logging
from typing import Any

from .cache import PriceCache
from .interface import MarketDataSource

logger = logging.getLogger(__name__)


class MassiveDataSource(MarketDataSource):
    """MarketDataSource backed by the Massive (Polygon.io) REST API.

    Rate limits:
      - Free tier:  5 req/min  → poll_interval=15.0s (default)
      - Paid tiers: higher     → poll_interval=2-5s
    """

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._interval = poll_interval
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._client: Any = None  # Lazy-initialized in start()

    async def start(self, tickers: list[str]) -> None:
        # Lazy import: the 'massive' package is only needed when this source is active.
        # Students using the simulator don't need it installed at all.
        from massive import RESTClient
        self._client = RESTClient(api_key=self._api_key)
        self._tickers = list(tickers)

        # Immediate first poll so the cache has data before the loop delay
        await self._poll_once()

        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, %.1fs interval",
            len(tickers),
            self._interval,
        )

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._client = None
        logger.info("Massive poller stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        if ticker not in self._tickers:
            self._tickers.append(ticker)
            logger.info("Massive: added %s (appears on next poll)", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = ticker.upper().strip()
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)
        logger.info("Massive: removed %s", ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    async def _poll_loop(self) -> None:
        """Poll on interval. First poll already happened in start()."""
        while True:
            await asyncio.sleep(self._interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        """One poll cycle: fetch snapshots for all tickers, update cache."""
        if not self._tickers or not self._client:
            return
        try:
            snapshots = await asyncio.to_thread(self._fetch_snapshots)
            processed = 0
            for snap in snapshots:
                try:
                    price = snap.last_trade.price
                    # Massive timestamps are Unix milliseconds; convert to seconds
                    timestamp = snap.last_trade.timestamp / 1000.0
                    self._cache.update(ticker=snap.ticker, price=price, timestamp=timestamp)
                    processed += 1
                except (AttributeError, TypeError) as e:
                    logger.warning("Skipping snapshot for %s: %s", getattr(snap, "ticker", "?"), e)
            logger.debug("Massive poll: %d/%d tickers updated", processed, len(self._tickers))
        except Exception as e:
            logger.error("Massive poll failed: %s", e)
            # Don't re-raise — the loop retries on the next interval.

    def _fetch_snapshots(self) -> list:
        """Synchronous Massive API call. Runs in asyncio.to_thread()."""
        from massive.rest.models import SnapshotMarketType
        return self._client.get_snapshot_all(
            market_type=SnapshotMarketType.STOCKS,
            tickers=self._tickers,
        )
```

### Massive API Response Structure

The fields we actually use from the snapshot response:

```json
{
  "results": [
    {
      "ticker": "AAPL",
      "lastTrade": {
        "p": 191.75,          ← snap.last_trade.price
        "t": 1685018405932    ← snap.last_trade.timestamp (Unix ms)
      },
      "todaysChangePercent": 0.6544,
      "prevDay": { "c": 190.50 }
    }
  ]
}
```

### Error Handling Philosophy

| Error | Behavior |
|-------|----------|
| 401 Unauthorized | Logged as error. Loop keeps running. |
| 429 Rate Limited | Logged as error. Retries after `poll_interval`. |
| Network timeout | Logged as error. Retries automatically. |
| Malformed snapshot | Individual ticker skipped. Others still processed. |
| All tickers fail | Cache retains last-known prices. SSE streams stale data (better than blank). |

---

## 9. Factory — `factory.py`

The single file that decides which data source to use. All routing on `MASSIVE_API_KEY` is done here — nowhere else.

```python
# backend/app/market/factory.py
from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource

logger = logging.getLogger(__name__)


def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """Select the market data source based on environment variables.

    Returns an unstarted source — caller must await source.start(tickers).
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()

    if api_key:
        from .massive_client import MassiveDataSource
        logger.info("Market data source: Massive API (real data)")
        return MassiveDataSource(api_key=api_key, price_cache=price_cache)
    else:
        from .simulator import SimulatorDataSource
        logger.info("Market data source: GBM Simulator")
        return SimulatorDataSource(price_cache=price_cache)
```

**Usage:**
```python
price_cache = PriceCache()
source = create_market_data_source(price_cache)
await source.start(["AAPL", "GOOGL", "MSFT", ...])
```

**Adding a third data source** (e.g., Alpaca):
1. Create `backend/app/market/alpaca_client.py`, implement `MarketDataSource`
2. Add one condition to `factory.py`:
```python
alpaca_key = os.environ.get("ALPACA_API_KEY", "").strip()
if alpaca_key:
    from .alpaca_client import AlpacaDataSource
    return AlpacaDataSource(api_key=alpaca_key, price_cache=price_cache)
```
No other files need to change.

---

## 10. SSE Streaming Endpoint — `stream.py`

Long-lived HTTP connection. The client connects with `EventSource`; the server pushes JSON price snapshots every ~500ms. Reads exclusively from `PriceCache` — the data source is invisible to this layer.

```python
# backend/app/market/stream.py
from __future__ import annotations

import asyncio
import json
import logging

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/stream", tags=["streaming"])


def create_stream_router(price_cache: PriceCache) -> APIRouter:
    """Factory: creates the SSE router with an injected PriceCache reference."""

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        """SSE endpoint for live price updates.

        Each event:
            data: {"AAPL": {PriceUpdate.to_dict()}, "MSFT": {...}, ...}

        The browser's EventSource auto-reconnects (built-in retry behavior).
        """
        return StreamingResponse(
            _generate_events(price_cache, request),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # Disable nginx buffering if proxied
            },
        )

    return router


async def _generate_events(
    price_cache: PriceCache,
    request: Request,
    interval: float = 0.5,
) -> None:
    # Tell the client to retry after 1 second on disconnect
    yield "retry: 1000\n\n"

    last_version = -1
    client_ip = request.client.host if request.client else "unknown"
    logger.info("SSE client connected: %s", client_ip)

    try:
        while True:
            if await request.is_disconnected():
                logger.info("SSE client disconnected: %s", client_ip)
                break

            current_version = price_cache.version
            if current_version != last_version:
                last_version = current_version
                prices = price_cache.get_all()
                if prices:
                    payload = json.dumps({t: u.to_dict() for t, u in prices.items()})
                    yield f"data: {payload}\n\n"

            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        logger.info("SSE stream cancelled for: %s", client_ip)
```

### SSE Wire Format

Each event the frontend receives:
```
retry: 1000

data: {"AAPL":{"ticker":"AAPL","price":190.50,"previous_price":190.42,"timestamp":1707580800.5,"change":0.08,"change_percent":0.042,"direction":"up"},"MSFT":{...}}

```

### Frontend Usage

```typescript
const eventSource = new EventSource('/api/stream/prices');

eventSource.onmessage = (event) => {
    const prices = JSON.parse(event.data) as Record<string, PriceUpdate>;
    for (const [ticker, update] of Object.entries(prices)) {
        updateWatchlistRow(ticker, update);
        accumulateSparklinePoint(ticker, update.price);
        if (selectedTicker === ticker) updateMainChart(update);
    }
};

eventSource.onerror = () => {
    setConnectionStatus('reconnecting');  // EventSource retries automatically
};
```

---

## 11. Package Exports — `__init__.py`

```python
# backend/app/market/__init__.py
"""Market data subsystem for FinAlly.

All external imports should come from this module — never reach into submodules.
"""

from .cache import PriceCache
from .factory import create_market_data_source
from .interface import MarketDataSource
from .models import PriceUpdate
from .stream import create_stream_router

__all__ = [
    "PriceUpdate",
    "PriceCache",
    "MarketDataSource",
    "create_market_data_source",
    "create_stream_router",
]
```

Rest of backend imports look like:
```python
from app.market import PriceCache, PriceUpdate, create_market_data_source
```

---

## 12. FastAPI Lifecycle Integration

**In `backend/app/main.py`:**

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI, Depends

from app.market import PriceCache, MarketDataSource, create_market_data_source, create_stream_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    price_cache = PriceCache()
    app.state.price_cache = price_cache

    source = create_market_data_source(price_cache)
    app.state.market_source = source

    initial_tickers = await load_watchlist_tickers()  # reads from SQLite
    await source.start(initial_tickers)

    stream_router = create_stream_router(price_cache)
    app.include_router(stream_router)

    yield  # App is running

    # Shutdown
    await source.stop()


app = FastAPI(title="FinAlly", lifespan=lifespan)


def get_price_cache() -> PriceCache:
    return app.state.price_cache


def get_market_source() -> MarketDataSource:
    return app.state.market_source
```

**Using the cache and source in route handlers:**

```python
from fastapi import APIRouter, Depends, HTTPException

router = APIRouter(prefix="/api")


@router.post("/portfolio/trade")
async def execute_trade(
    trade: TradeRequest,
    price_cache: PriceCache = Depends(get_price_cache),
):
    current_price = price_cache.get_price(trade.ticker)
    if current_price is None:
        raise HTTPException(400, f"No price available for {trade.ticker}. Try again in a moment.")
    # fill at current_price ...


@router.post("/watchlist")
async def add_to_watchlist(
    payload: WatchlistAdd,
    source: MarketDataSource = Depends(get_market_source),
):
    await db.insert_watchlist_ticker(payload.ticker)
    await source.add_ticker(payload.ticker)
    return {"ticker": payload.ticker}


@router.delete("/watchlist/{ticker}")
async def remove_from_watchlist(
    ticker: str,
    source: MarketDataSource = Depends(get_market_source),
):
    await db.delete_watchlist_ticker(ticker)
    position = await db.get_position(ticker)
    # Keep tracking if user holds shares; portfolio valuation needs the price
    if position is None or position.quantity == 0:
        await source.remove_ticker(ticker)
    return {"status": "ok"}
```

---

## 13. Watchlist Coordination

### Adding a Ticker

```
POST /api/watchlist {"ticker": "PYPL"}
  → Validate ticker format (1–5 uppercase letters)
  → INSERT INTO watchlist (user_id, ticker, ...)
  → await source.add_ticker("PYPL")
      Simulator: add to GBMSimulator, rebuild Cholesky, seed cache immediately
      Massive:   append to ticker list (appears on next poll in ≤15s)
  → Return {ticker, current_price (if available)}
```

### Removing a Ticker

```
DELETE /api/watchlist/PYPL
  → DELETE FROM watchlist WHERE ticker='PYPL'
  → Check positions table for open PYPL position
      If no position (or quantity=0): await source.remove_ticker("PYPL")
        → removes from cache and stops tracking
      If position held: leave source tracking (portfolio valuation needs price)
  → Return {status: "ok"}
```

### Why keep tracking tickers with open positions?

Portfolio P&L calculation (`GET /api/portfolio`) needs live prices for all positions, not just watchlisted ones. Removing a ticker from the watchlist should not break portfolio valuation.

---

## 14. Testing Strategy

### Unit Tests — GBMSimulator

```python
# backend/tests/market/test_simulator.py
import pytest
from app.market.simulator import GBMSimulator
from app.market.seed_prices import SEED_PRICES


class TestGBMSimulator:

    def test_step_returns_all_tickers(self):
        sim = GBMSimulator(["AAPL", "GOOGL"])
        assert set(sim.step().keys()) == {"AAPL", "GOOGL"}

    def test_prices_always_positive(self):
        # GBM uses exp() so prices can never go negative
        sim = GBMSimulator(["AAPL"])
        for _ in range(10_000):
            assert sim.step()["AAPL"] > 0

    def test_initial_price_matches_seed(self):
        sim = GBMSimulator(["AAPL"])
        assert sim.get_price("AAPL") == SEED_PRICES["AAPL"]

    def test_unknown_ticker_gets_random_price(self):
        sim = GBMSimulator(["ZZZZ"])
        assert 50.0 <= sim.get_price("ZZZZ") <= 300.0

    def test_add_ticker_appears_in_step(self):
        sim = GBMSimulator(["AAPL"])
        sim.add_ticker("TSLA")
        assert "TSLA" in sim.step()

    def test_remove_ticker_absent_from_step(self):
        sim = GBMSimulator(["AAPL", "GOOGL"])
        sim.remove_ticker("GOOGL")
        result = sim.step()
        assert "GOOGL" not in result
        assert "AAPL" in result

    def test_add_duplicate_is_noop(self):
        sim = GBMSimulator(["AAPL"])
        sim.add_ticker("AAPL")
        assert len(sim._tickers) == 1

    def test_remove_nonexistent_is_noop(self):
        sim = GBMSimulator(["AAPL"])
        sim.remove_ticker("NOPE")  # Must not raise

    def test_empty_step(self):
        assert GBMSimulator([]).step() == {}

    def test_cholesky_none_for_single_ticker(self):
        sim = GBMSimulator(["AAPL"])
        assert sim._cholesky is None

    def test_cholesky_exists_for_two_tickers(self):
        sim = GBMSimulator(["AAPL", "GOOGL"])
        assert sim._cholesky is not None
```

### Unit Tests — PriceCache

```python
# backend/tests/market/test_cache.py
from app.market.cache import PriceCache


class TestPriceCache:

    def test_update_and_get(self):
        cache = PriceCache()
        update = cache.update("AAPL", 190.50)
        assert update.price == 190.50
        assert cache.get("AAPL") == update

    def test_first_update_is_flat(self):
        cache = PriceCache()
        update = cache.update("AAPL", 190.00)
        assert update.direction == "flat"
        assert update.previous_price == 190.00

    def test_direction_up(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        assert cache.update("AAPL", 191.00).direction == "up"

    def test_direction_down(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        assert cache.update("AAPL", 189.00).direction == "down"

    def test_remove(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        cache.remove("AAPL")
        assert cache.get("AAPL") is None

    def test_get_all_snapshot(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        cache.update("GOOGL", 175.00)
        assert set(cache.get_all().keys()) == {"AAPL", "GOOGL"}

    def test_version_increments_on_update(self):
        cache = PriceCache()
        v0 = cache.version
        cache.update("AAPL", 190.00)
        assert cache.version == v0 + 1

    def test_get_price_convenience(self):
        cache = PriceCache()
        cache.update("AAPL", 190.50)
        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("NOPE") is None
```

### Integration Tests — SimulatorDataSource

```python
# backend/tests/market/test_simulator_source.py
import asyncio
import pytest
from app.market.cache import PriceCache
from app.market.simulator import SimulatorDataSource


@pytest.mark.asyncio
class TestSimulatorDataSource:

    async def test_start_seeds_cache_immediately(self):
        cache = PriceCache()
        source = SimulatorDataSource(price_cache=cache, update_interval=0.1)
        await source.start(["AAPL", "GOOGL"])
        # Seed prices present before first loop tick
        assert cache.get("AAPL") is not None
        assert cache.get("GOOGL") is not None
        await source.stop()

    async def test_stop_is_idempotent(self):
        cache = PriceCache()
        source = SimulatorDataSource(price_cache=cache, update_interval=0.1)
        await source.start(["AAPL"])
        await source.stop()
        await source.stop()  # Second stop must not raise

    async def test_add_and_remove_ticker(self):
        cache = PriceCache()
        source = SimulatorDataSource(price_cache=cache, update_interval=0.1)
        await source.start(["AAPL"])

        await source.add_ticker("TSLA")
        assert "TSLA" in source.get_tickers()
        assert cache.get("TSLA") is not None

        await source.remove_ticker("TSLA")
        assert "TSLA" not in source.get_tickers()
        assert cache.get("TSLA") is None

        await source.stop()
```

### Unit Tests — MassiveDataSource (mocked)

```python
# backend/tests/market/test_massive.py
from unittest.mock import MagicMock, patch
import pytest
from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource


def _mock_snapshot(ticker: str, price: float, ts_ms: int = 1707580800000) -> MagicMock:
    snap = MagicMock()
    snap.ticker = ticker
    snap.last_trade.price = price
    snap.last_trade.timestamp = ts_ms
    return snap


@pytest.mark.asyncio
class TestMassiveDataSource:

    async def test_poll_updates_cache(self):
        cache = PriceCache()
        source = MassiveDataSource(api_key="test", price_cache=cache, poll_interval=999)
        source._tickers = ["AAPL", "GOOGL"]
        snapshots = [_mock_snapshot("AAPL", 190.50), _mock_snapshot("GOOGL", 175.25)]

        with patch.object(source, "_fetch_snapshots", return_value=snapshots):
            await source._poll_once()

        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("GOOGL") == 175.25

    async def test_malformed_snapshot_is_skipped(self):
        cache = PriceCache()
        source = MassiveDataSource(api_key="test", price_cache=cache, poll_interval=999)
        source._tickers = ["AAPL", "BAD"]

        good = _mock_snapshot("AAPL", 190.50)
        bad = MagicMock()
        bad.ticker = "BAD"
        bad.last_trade = None  # Causes AttributeError on .price

        with patch.object(source, "_fetch_snapshots", return_value=[good, bad]):
            await source._poll_once()

        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("BAD") is None

    async def test_api_error_does_not_crash(self):
        cache = PriceCache()
        source = MassiveDataSource(api_key="test", price_cache=cache, poll_interval=999)
        source._tickers = ["AAPL"]

        with patch.object(source, "_fetch_snapshots", side_effect=Exception("network error")):
            await source._poll_once()  # Must not raise

        assert cache.get_price("AAPL") is None

    async def test_remove_ticker_clears_cache(self):
        cache = PriceCache()
        cache.update("AAPL", 190.00)
        source = MassiveDataSource(api_key="test", price_cache=cache, poll_interval=999)
        source._tickers = ["AAPL", "GOOGL"]

        await source.remove_ticker("AAPL")

        assert "AAPL" not in source.get_tickers()
        assert cache.get("AAPL") is None
```

---

## 15. Error Handling & Edge Cases

### Empty watchlist at startup

`source.start([])` is valid. The simulator creates no prices; the Massive poller skips its API call. SSE sends empty events. The moment the user adds a ticker, the source starts tracking it — no restart required.

### Price cache miss during trade execution

```python
price = price_cache.get_price(ticker)
if price is None:
    raise HTTPException(
        status_code=400,
        detail=f"Price not yet available for {ticker}. Please wait a moment.",
    )
```

The simulator avoids this by seeding the cache in `add_ticker()`. The Massive client may have a brief gap (up to `poll_interval` seconds) after adding a new ticker — the 400 response with a clear message is the correct behavior.

### Massive API key invalid or expired

The poller logs a `401` error and keeps retrying. The cache retains last-known prices. SSE keeps streaming. The connection status indicator on the frontend stays green (SSE works; the data just doesn't update). Fix: correct `.env` and restart.

### Thread safety under load

`PriceCache` uses `threading.Lock`. The critical section is a dict lookup + assignment — typically nanoseconds. With 10 tickers at 2 updates/second and dozens of SSE readers, contention is negligible.

### Simulator runs 24/7

The simulator does not halt at 4pm or on weekends. Prices drift continuously. Session change % in the watchlist is relative to the seed price at process start — not a real market open/close.

---

## 16. Configuration Reference

| Parameter | Location | Default | Effect |
|-----------|----------|---------|--------|
| `MASSIVE_API_KEY` | Environment variable | `""` | Set and non-empty → use Massive API; empty → use simulator |
| `update_interval` | `SimulatorDataSource.__init__` | `0.5` s | Simulator tick rate; also controls SSE event frequency |
| `poll_interval` | `MassiveDataSource.__init__` | `15.0` s | Massive API poll interval (free tier: ≤15s) |
| `event_probability` | `GBMSimulator.__init__` | `0.001` | Per-ticker, per-tick chance of a 2–5% shock event |
| `dt` | `GBMSimulator.__init__` | `~8.5e-8` | GBM time step (fraction of a trading year at 500ms) |
| SSE push interval | `_generate_events()` | `0.5` s | Client update cadence |
| SSE retry directive | `_generate_events()` | `1000` ms | Browser `EventSource` reconnection delay |

**To make the demo more dramatic:**
- Increase `sigma` values in `seed_prices.py` (e.g., `TSLA: 0.80`)
- Increase `event_probability` to `0.005` (one event per ~10 seconds with 10 tickers)

**To run with real market data:**
```bash
# .env
MASSIVE_API_KEY=your_polygon_api_key_here
```
The factory automatically selects `MassiveDataSource` on next startup.
