# Market Simulator — Design & Code Structure

The simulator generates realistic-looking stock price movements without any external API. It is the default data source when `MASSIVE_API_KEY` is not set.

---

## Design Goals

- Prices move continuously and believably — not random noise
- Stocks in the same sector move together (correlations)
- Occasional dramatic single-ticker events add drama
- Adding or removing a watched ticker at runtime works without restart
- Zero external dependencies beyond `numpy`

---

## Mathematical Model: Geometric Brownian Motion

The simulator uses **Geometric Brownian Motion (GBM)**, the standard model for equity price processes in quantitative finance.

**Continuous-time SDE:**
```
dS = μ·S·dt + σ·S·dW
```

**Discrete update formula:**
```
S(t+dt) = S(t) · exp((μ - σ²/2)·dt + σ·√dt·Z)
```

Where:
- `S(t)` — current price
- `μ` (mu) — annualized drift (expected return), e.g., 0.05 = 5%/year
- `σ` (sigma) — annualized volatility, e.g., 0.22 = 22%/year
- `dt` — time step as a fraction of a trading year
- `Z` — standard normal random variable (correlated across tickers)

**Why the `(μ - σ²/2)` correction?**  
This is Itô's lemma correction. Without it, the expected price would drift upward faster than intended because the log-normal distribution has a positive skew. The correction makes `E[S(t+dt)] = S(t)·exp(μ·dt)` as intended.

**Time step calculation:**
```python
# 500ms tick expressed as a fraction of a trading year
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600   # 5,896,800 seconds
DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR    # ≈ 8.48e-8
```

At this tiny dt, each tick produces sub-cent moves. Volatility accumulates naturally over simulated time.

---

## Correlated Moves via Cholesky Decomposition

Real stocks are correlated: when the Nasdaq drops, most tech stocks drop together. The simulator replicates this using the **Cholesky decomposition** of a correlation matrix.

**Algorithm:**
1. Build an `n×n` correlation matrix `Σ` where `Σ[i,j]` is the correlation between tickers `i` and `j`
2. Compute the Cholesky factor `L` such that `L·Lᵀ = Σ`
3. Each tick: generate `n` independent standard normal draws `z`
4. Apply `z_corr = L · z` to get correlated draws
5. Use `z_corr[i]` as the `Z` for ticker `i` in the GBM formula

```python
# Build correlation matrix
corr = np.eye(n)
for i in range(n):
    for j in range(i + 1, n):
        rho = _pairwise_correlation(tickers[i], tickers[j])
        corr[i, j] = rho
        corr[j, i] = rho

cholesky = np.linalg.cholesky(corr)

# Each tick
z_independent = np.random.standard_normal(n)
z_correlated = cholesky @ z_independent
```

**Correlation structure:**

| Pair | Coefficient | Rationale |
|---|---|---|
| Tech ↔ Tech | 0.6 | AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX move together |
| Finance ↔ Finance | 0.5 | JPM, V move together |
| TSLA ↔ anything | 0.3 | TSLA does its own thing despite being in tech |
| Cross-sector | 0.3 | Weak baseline correlation (market-wide moves) |
| Unknown ticker | 0.3 | Default for dynamically added tickers |

When a ticker is added or removed, `_rebuild_cholesky()` reconstructs the full decomposition. It's `O(n²)` but `n` stays small (< 50 tickers), so it's fast.

---

## Random Events

Every tick, each ticker has a 0.1% chance (`event_probability=0.001`) of a sudden 2–5% move:

```python
if random.random() < self._event_prob:
    shock_magnitude = random.uniform(0.02, 0.05)
    shock_sign = random.choice([-1, 1])
    self._prices[ticker] *= 1 + shock_magnitude * shock_sign
```

With 10 tickers at 2 ticks/second, expect roughly one event every 50 seconds. This creates the dramatic single-ticker spikes that make the demo look alive.

---

## Seed Prices and Parameters

Defined in `backend/app/market/seed_prices.py`:

```python
SEED_PRICES = {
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

TICKER_PARAMS = {
    "AAPL":  {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT":  {"sigma": 0.20, "mu": 0.05},
    "AMZN":  {"sigma": 0.28, "mu": 0.05},
    "TSLA":  {"sigma": 0.50, "mu": 0.03},  # high volatility
    "NVDA":  {"sigma": 0.40, "mu": 0.08},  # high vol + strong drift
    "META":  {"sigma": 0.30, "mu": 0.05},
    "JPM":   {"sigma": 0.18, "mu": 0.04},  # low vol (bank)
    "V":     {"sigma": 0.17, "mu": 0.04},  # low vol (payments)
    "NFLX":  {"sigma": 0.35, "mu": 0.05},
}

# Fallback for dynamically added tickers
DEFAULT_PARAMS = {"sigma": 0.25, "mu": 0.05}
```

Tickers not in `SEED_PRICES` start at a random price between $50 and $300. Tickers not in `TICKER_PARAMS` use `DEFAULT_PARAMS`.

---

## Code Structure

### `GBMSimulator` (pure math, no I/O)

The simulation engine. Knows nothing about asyncio, FastAPI, or the cache.

```python
class GBMSimulator:
    def __init__(self, tickers: list[str], dt: float, event_probability: float)

    def step(self) -> dict[str, float]:
        """Advance one tick. Returns {ticker: new_price}. Called every 500ms."""

    def add_ticker(self, ticker: str) -> None:
        """Add ticker, rebuild Cholesky. O(n²)."""

    def remove_ticker(self, ticker: str) -> None:
        """Remove ticker, rebuild Cholesky. O(n²)."""

    def get_price(self, ticker: str) -> float | None
    def get_tickers(self) -> list[str]
```

`step()` is the hot path. It runs in the asyncio event loop (no blocking I/O), so it must stay fast. Current cost: one `np.random.standard_normal(n)`, one matrix-vector multiply, n scalar exponentials. Well under 1ms for n < 50.

### `SimulatorDataSource` (asyncio wrapper)

Implements `MarketDataSource`. Owns the background task and PriceCache writes.

```python
class SimulatorDataSource(MarketDataSource):
    def __init__(self, price_cache: PriceCache, update_interval: float = 0.5,
                 event_probability: float = 0.001)

    async def start(self, tickers: list[str]) -> None:
        # Creates GBMSimulator, seeds cache with initial prices,
        # starts asyncio background task

    async def stop(self) -> None:
        # Cancels background task, awaits CancelledError

    async def add_ticker(self, ticker: str) -> None:
        # Delegates to GBMSimulator.add_ticker(), seeds cache immediately

    async def remove_ticker(self, ticker: str) -> None:
        # Delegates to GBMSimulator.remove_ticker(), removes from cache

    def get_tickers(self) -> list[str]

    async def _run_loop(self) -> None:
        # Core loop: step() → update cache → sleep(interval)
```

**Initial seeding:** On `start()`, all tickers get their seed price written to the cache immediately. The SSE stream therefore has data to send from the very first client connection — no waiting for the first tick.

**Dynamic tickers:** When `add_ticker()` is called, the new ticker's current price is seeded into the cache right away. It will appear in the next SSE event within 500ms.

---

## Background Task Lifecycle

```
start(tickers)
    │
    ├─ create GBMSimulator(tickers)
    ├─ seed PriceCache with initial prices
    └─ create asyncio.Task(_run_loop)

_run_loop()
    └─ while True:
           prices = sim.step()           # compute new prices
           for ticker, price in prices:
               cache.update(ticker, price)
           await asyncio.sleep(0.5)      # yield to event loop

stop()
    └─ task.cancel()
    └─ await task  # absorbs CancelledError
```

The task is named `"simulator-loop"` for debuggability (`asyncio.all_tasks()` shows it).

---

## What Happens at Market Close / Overnight

The simulator runs continuously — it does not halt at 4pm or on weekends. Prices drift continuously. This is appropriate for a demo: the app is always live. The session change % shown in the watchlist is relative to the seed price at process start, not a real market open.

---

## Tuning Parameters

| Parameter | Default | Effect |
|---|---|---|
| `update_interval` | 0.5s | How often `step()` runs; also SSE event frequency |
| `event_probability` | 0.001 | Per-ticker, per-tick chance of a sudden 2-5% move |
| `dt` | `0.5/5_896_800` | Time step; changing this scales volatility accumulation |
| `sigma` (per ticker) | 0.17–0.50 | Annualized vol; higher = more dramatic price swings |
| `mu` (per ticker) | 0.03–0.08 | Annualized drift; subtle at 500ms ticks |

To make prices move more dramatically (e.g., for a faster demo), increase `sigma` values in `seed_prices.py` or increase `event_probability`. To freeze prices completely, set `update_interval` very high.

---

## Demo Script

```bash
cd backend
uv run market_data_demo.py
```

Runs a live terminal dashboard showing simulated prices updating in real time. Useful for verifying the simulator behavior without starting the full application.
