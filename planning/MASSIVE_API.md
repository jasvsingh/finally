# Massive API (formerly Polygon.io) — Reference

Massive is the rebranded Polygon.io data platform. The REST API is backward-compatible: old `api.polygon.io` URLs still work, and the new canonical base is `api.polygon.io` (Massive documentation also references `api.massive.com`). The Python package is `polygon-api-client` (installable as `massive` on newer versions).

## Authentication

Pass your API key as a query parameter or in the `Authorization` header:

```bash
# Query parameter (simplest)
GET https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers?apiKey=YOUR_KEY

# Authorization header
GET https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers
Authorization: Bearer YOUR_KEY
```

The environment variable in this project is `MASSIVE_API_KEY`.

---

## Key Endpoints

### 1. Multi-Ticker Snapshot (primary endpoint for this project)

**`GET /v2/snapshot/locale/us/markets/stocks/tickers`**

Returns the latest trade, quote, minute bar, and day bar for a list of tickers in one request. This is the only endpoint used by `MassiveDataSource`.

```
GET https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers
    ?tickers=AAPL,MSFT,GOOGL,AMZN,TSLA,NVDA,META,JPM,V,NFLX
    &apiKey=YOUR_KEY
```

**Response:**
```json
{
  "status": "OK",
  "count": 10,
  "results": [
    {
      "ticker": "AAPL",
      "updated": 1685018405932,
      "todaysChange": 1.25,
      "todaysChangePercent": 0.6544,
      "day": {
        "o": 190.50,
        "h": 192.45,
        "l": 189.99,
        "c": 191.75,
        "v": 52847932,
        "vw": 191.23
      },
      "min": {
        "av": 1234567,
        "o": 191.60,
        "h": 191.85,
        "l": 191.50,
        "c": 191.70,
        "v": 234567,
        "vw": 191.65,
        "t": 1685018400000
      },
      "prevDay": {
        "o": 189.50,
        "h": 191.20,
        "l": 188.99,
        "c": 190.50,
        "v": 48392847,
        "vw": 190.10
      },
      "lastTrade": {
        "p": 191.75,
        "s": 100,
        "t": 1685018405932,
        "x": 11,
        "c": [0],
        "e": 12
      },
      "lastQuote": {
        "P": 191.76,
        "p": 191.74,
        "S": 500,
        "s": 300,
        "t": 1685018405812,
        "x": 4,
        "X": 11
      }
    }
  ]
}
```

**Fields used by this project:**
- `results[].ticker` — symbol
- `results[].lastTrade.p` — last trade price (the live price)
- `results[].lastTrade.t` — last trade timestamp (Unix milliseconds)
- `results[].todaysChangePercent` — session change % (for watchlist display)
- `results[].prevDay.c` — previous day close (for session change calculation)

---

### 2. Historical Aggregate Bars (for chart data)

**`GET /v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from}/{to}`**

Used to populate the main chart when a user clicks a ticker. Not polled continuously.

```
# Daily bars — last 30 trading days
GET https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2025-04-30/2025-05-30
    ?adjusted=true&sort=asc&limit=50&apiKey=YOUR_KEY

# 5-minute bars — intraday
GET https://api.polygon.io/v2/aggs/ticker/AAPL/range/5/minute/2025-05-30/2025-05-30
    ?adjusted=true&sort=asc&apiKey=YOUR_KEY
```

**Response:**
```json
{
  "status": "OK",
  "count": 21,
  "results": [
    {
      "t": 1685018400000,
      "o": 190.50,
      "h": 192.45,
      "l": 189.99,
      "c": 191.75,
      "v": 52847932,
      "vw": 191.23,
      "n": 847293
    }
  ]
}
```

**Fields:**
- `t` — bar start timestamp (Unix milliseconds)
- `o`, `h`, `l`, `c` — open, high, low, close
- `v` — volume
- `vw` — volume-weighted average price
- `n` — number of transactions in the bar

**Timespans:** `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`

---

### 3. Previous Day OHLC

**`GET /v1/open-close/{ticker}/{date}`**

Returns the full OHLCV data plus pre/after-market for a specific date.

```
GET https://api.polygon.io/v1/open-close/AAPL/2025-05-30
    ?adjusted=true&apiKey=YOUR_KEY
```

**Response:**
```json
{
  "status": "OK",
  "from": "2025-05-30",
  "symbol": "AAPL",
  "open": 190.50,
  "high": 192.45,
  "low": 189.99,
  "close": 191.75,
  "volume": 52847932,
  "afterHours": 191.80,
  "preMarket": 190.25
}
```

---

## Rate Limits

| Plan | Requests/Minute | Data Freshness |
|---|---|---|
| Free | 5 | 15-minute delay |
| Starter | 15–60 | 15-minute delay |
| Developer | 30–60 | 15-minute delay |
| Advanced | Unlimited | Real-time |
| Business | Unlimited | Real-time |

**For this project:** The free tier's 5 req/min limit means polling every 15 seconds (`poll_interval=15.0`). At 1 request per poll (all watchlist tickers batched into one snapshot call), this uses less than 4 req/min and stays well within the limit.

Note: on the free tier, prices are delayed by 15 minutes during market hours. The simulator is usually a better choice for demos since it moves in real-time.

---

## Python SDK

The official SDK is `polygon-api-client`. In this project it is imported as `massive`:

```toml
# backend/pyproject.toml
dependencies = [
    "massive>=1.0.0",  # polygon-api-client rebranded
]
```

**Core usage pattern:**

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType

client = RESTClient(api_key="YOUR_KEY")

# Fetch snapshots for multiple tickers (synchronous)
snapshots = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,
    tickers=["AAPL", "MSFT", "GOOGL"],
)

for snap in snapshots:
    print(f"{snap.ticker}: ${snap.last_trade.price}")
    print(f"  Last trade at: {snap.last_trade.timestamp}")   # Unix ms
    print(f"  Today's change: {snap.todays_change_percent:.2f}%")

# Historical bars (daily, last 30 days)
from datetime import date, timedelta
aggs = client.get_aggs(
    ticker="AAPL",
    multiplier=1,
    timespan="day",
    from_=str(date.today() - timedelta(days=30)),
    to=str(date.today()),
    adjusted=True,
    sort="asc",
)
for bar in aggs:
    print(f"{bar.timestamp}: close={bar.close}, vol={bar.volume}")
```

**Important:** The `RESTClient` is synchronous. In async FastAPI code, run it in a thread:

```python
import asyncio
from massive import RESTClient

client = RESTClient(api_key=api_key)

# In an async function:
snapshots = await asyncio.to_thread(
    client.get_snapshot_all,
    market_type=SnapshotMarketType.STOCKS,
    tickers=tickers,
)
```

This is exactly how `MassiveDataSource._poll_once()` works — see `backend/app/market/massive_client.py`.

---

## Error Handling

Common failure modes and their causes:

| HTTP Status | Cause | Recovery |
|---|---|---|
| 401 Unauthorized | Invalid or missing API key | Check `MASSIVE_API_KEY` env var |
| 403 Forbidden | Feature not on your plan | Upgrade plan or use simulator |
| 429 Too Many Requests | Exceeded rate limit | Increase `poll_interval` |
| 503 Service Unavailable | Massive outage | Retry with exponential backoff |

`MassiveDataSource` catches all exceptions in `_poll_once()` and logs them without crashing — the polling loop retries on the next interval automatically.

---

## WebSocket (Not Used)

Massive offers WebSocket feeds for real-time tick data:

```
wss://socket.polygon.io/stocks
```

Subscribe to trades (`T.AAPL`), quotes (`Q.AAPL`), or second/minute aggregates (`A.AAPL` / `AM.AAPL`). WebSocket access requires an Advanced or Business plan. This project uses REST polling exclusively — it is simpler, sufficient, and works on the free tier.
