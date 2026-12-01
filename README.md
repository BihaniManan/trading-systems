# Quant Systems Engineering Assessment

Two independent Python modules:

| Module | Run | What it does |
|---|---|---|
| **`market_data/`** | `python -m market_data demo` | Ingests live ticks over WebSocket from a local publisher, distributes them to several strategies over **one** upstream connection, builds one-minute OHLC candles on **exchange** time, and persists completed candles to CSV. |
| **`order_executor/`** | `python -m order_executor` | Executes place / modify / cancel actions from many concurrent producers while guaranteeing **at most 10 actions in any rolling second**, all action types combined. A simulated exchange records every dispatched action with its timestamp in CSV. |

The two modules share no code and neither imports the other. Each runs and is
tested on its own. Both are pure `asyncio`. `order_executor` uses only the
standard library, and `market_data` needs one package (`websockets`). There are
no databases, no external services and no API keys.

---

## Contents
1. [Requirements and setup](#1-requirements-and-setup)
2. [Running the modules](#2-running-the-modules)
3. [Running the tests](#3-running-the-tests)
4. [Architecture: layers](#4-architecture-layers)
5. [Market data module: how it works](#5-market-data-module)
6. [Order executor module: how it works](#6-order-executor-module)
7. [Interpretations and assumptions](#7-interpretations-and-assumptions)
8. [Design decisions](#8-design-decisions)
9. [Performance considerations](#9-performance-considerations)
10. [How to scale](#10-how-to-scale)
11. [Project layout](#11-project-layout)

---

## 1. Requirements and setup

* **Python 3.11 or later.** Tested on 3.11.18 and 3.12. Works on Linux, macOS and Windows.
* Dependencies are pinned:
  * `requirements.txt`: `websockets==17.4` (runtime, market data only)
  * `requirements-dev.txt`: adds `pytest==9.2.0`

**Linux / macOS**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

**Windows (PowerShell)**
```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

No other environment setup is needed. Output files go to `./output/`, which is created automatically.

---

## 2. Running the modules

### Market data

Run the publisher and the consumer as two processes (two terminals):
```bash
python -m market_data publisher --speed 30       # local exchange feed on ws://127.0.0.1:8765
python -m market_data consumer                   # ingest -> strategies + candles -> output/candles.csv
```
Or run both in one process, still talking over a real local WebSocket:
```bash
python -m market_data demo --duration 20         # Ctrl+C also works
```

* `--speed 30` makes exchange time run 30x faster, so a candle completes every 2 seconds.
  Candles depend only on the exchange timestamps in the ticks, so this changes nothing in the
  logic. The default is real time (`--speed 1`).
* The publisher injects duplicates, out-of-order ticks and malformed messages
  (`--duplicate-rate`, `--out-of-order-rate`, `--malformed-rate`). `--disconnect-every N` drops
  all clients every N seconds. The demo enables these so the handling is visible.
* Stop the consumer with **Ctrl+C**: open candles are flushed and the CSV is fsync'ed before exit.
* Add `-v` to also log the sample strategies' signals. Use `--help` on any command for all options.

Example output (`demo --duration 10 --seed 3`, some lines omitted):
```
09:31:47 INFO    connected to ws://127.0.0.1:54646, subscribed to ['HDFCBANK', 'INFY', 'RELIANCE', 'TCS']
09:31:47 INFO    CANDLE HDFCBANK  04:01  O 1709.85   H 1711.25   L 1708.75   C 1708.75   V 2009    trades 7
09:31:47 INFO    CANDLE INFY      04:01  O 1524.35   H 1524.35   L 1524.05   C 1524.25   V 1090    trades 4
09:31:49 INFO    CANDLE INFY      04:02  O 1525.4    H 1525.4    L 1523.9    C 1524.25   V 6144    trades 21
...
09:31:55 INFO    publisher: dropping 1 client(s) (fault injection)
09:31:55 INFO    connected to ws://127.0.0.1:54646, subscribed to ['HDFCBANK', 'INFY', 'RELIANCE', 'TCS']
09:31:55 INFO    CANDLE INFY      04:05  O 1525.8    H 1526.95   L 1524.95   C 1526.9    V 3928    trades 13
09:31:57 INFO    shutdown: saving 4 open (possibly partial) candle(s)
09:31:57 INFO    CANDLE INFY      04:06  O 1526.95   H 1528.2    L 1526.05   C 1527.2    V 3944    trades 13
09:31:57 INFO    FINAL received=473 invalid=1 duplicates=10 late=0 candles=24 connections=2 | sma-fast: 221 seen/0 dropped, sma-slow: 352 seen/0 dropped
```
The first candle (04:01) is short because the feed started partway through that minute.

`output/candles.csv`:
```
instrument,interval_start,open,high,low,close,volume,trades
HDFCBANK,2026-12-01T04:01:00Z,1709.85,1711.25,1708.75,1708.75,2009,7
INFY,2026-12-01T04:01:00Z,1524.35,1524.35,1524.05,1524.25,1090,4
RELIANCE,2026-12-01T04:01:00Z,2924.0,2924.85,2923.7,2923.7,1009,4
```

### Order executor

```bash
python -m order_executor                                   # 5 producers x 30 actions
python -m order_executor --producers 8 --actions 50 --latency-ms 300
```
Example output:
```
5 producers submitted 150 actions in 2.70s; 119 waiting in the queue

First seconds at the exchange:
  [  0s,   1s)  10 actions  (PLACE 8, MODIFY 2, CANCEL 0)
  [  1s,   2s)  10 actions  (PLACE 4, MODIFY 2, CANCEL 4)
  [  2s,   3s)  10 actions  (PLACE 5, MODIFY 2, CANCEL 3)
  [  3s,   4s)  10 actions  (PLACE 9, MODIFY 1, CANCEL 0)
  [  4s,   5s)  10 actions  (PLACE 9, MODIFY 0, CANCEL 1)

Sent to exchange : 150  {'PLACE': 122, 'MODIFY': 14, 'CANCEL': 14}
Withdrawn locally: 0 (order cancelled before it was sent, so no exchange action was needed)
Dispatch span    : 14.15s from first to last action (total run 14.19s)
Queue wait       : avg 5.93s, max 11.86s
Busiest rolling 1s window in output/exchange_actions.csv: 10 actions (limit 10) -> OK
```
The last line is computed from the **exchange's own CSV log**, not from the executor's
counters. 150 actions need at least 14 seconds at 10 per second, and they took 14.15 s, so
there was no idle capacity.

`output/exchange_actions.csv`:
```
seq,received_at_utc,elapsed_s,action,order_id,symbol,side,quantity,price
1,2026-12-01T03:57:28.203823Z,0.000187,PLACE,p0-0,TCS,BUY,95,3258
2,2026-12-01T03:57:28.203954Z,0.000318,PLACE,p1-0,INFY,SELL,1,3580
```

---

## 3. Running the tests

```bash
pytest                          # everything (~10 s)
pytest tests/market_data        # one module only
pytest tests/order_executor
```

| Area | What the tests prove |
|---|---|
| Parsing | The brief's example tick parses exactly (`25999.50` stays a `Decimal`). Timezone offsets are normalised to UTC. 12 kinds of bad message are rejected. |
| Candles | OHLCV values; half-open minute boundaries (`09:16:00.000` opens a new candle); out-of-order ticks ordered by timestamp; ticks for already-written candles dropped and counted; a quiet instrument still closed on time; instruments independent; flush on shutdown. |
| Distribution | Routing by instrument; one shared object per tick; a slow strategy loses its oldest ticks while others are unaffected and publishing never blocks; unsubscribe. |
| Duplicates | Exact replays dropped; a different trade at the same time kept; memory bounded. |
| CSV | Header written once; rows appended across restarts; exact decimals. |
| **Market data end to end** | Real WebSocket, publisher with all faults on and forced disconnects: the consumer reconnects, handles every fault, feeds the strategies, writes valid candles (each instrument-minute once, low ≤ open/close ≤ high), and shuts down cleanly. |
| **Rate limiter** | The 11th action waits for the next window; 57 concurrent callers can't bypass the limit and are served FIFO with no idle windows; the limit holds in real time under concurrent load. |
| **Executor** | 6 concurrent producers sending mixed actions share one limit (checked from the exchange CSV); one order's actions stay in submission order; cancelling an unsent order withdraws it at no cost; invalid actions are rejected locally; a slow exchange doesn't slow dispatching; close drains the queue then refuses new work. |
| **Layering** | `tests/test_layering.py` reads every file's imports: no layer imports a layer above it, and the two modules never import each other. |

---

## 4. Architecture: layers

Both modules use the **same layers**, in folders of the same names. Each file starts
with a header saying which layer it is in, what calls it, and what it calls, so the flow
can be followed file by file.

| Layer | Market data | Order executor | Job |
|---|---|---|---|
| **[1] Entry** | `transport/` | `api/` | Receives input (raw WebSocket messages / producer calls). No business logic. Plays the part of HTTP routes. |
| **[2] Handlers** | `handlers/` | `handlers/` | Validate input; reject bad input early; map it to domain objects. |
| **[3] Services** | `services/` | `services/` | Business logic. No I/O of their own. |
| **[4] Repositories / gateways** | `repositories/` | `repositories/`, `gateways/` | The only code that touches files or the outside world. Each sits behind a small interface. |
| Mappers | `mappers/` | `mappers/` | Every conversion between layers, in one place. |
| Domain | `domain/` | `domain/` | Data classes and errors. Depends on nothing. |
| Wiring | `app.py` | `app.py` | **The only place that connects the layers.** Builds them bottom-up and owns startup and shutdown. |
| Settings / CLI | `config.py`, `__main__.py` | `config.py`, `__main__.py`, `demo.py` | No logic. |

**Rule:** a layer may call the layer below it, never the one above. This is enforced by
`tests/test_layering.py`, which reads every file's imports and fails the build if an arrow
points the wrong way (for example, a repository importing a service).

---

## 5. Market data module

### Flow of one message
```
 publisher/feed_server.py            local exchange feed (separate system: shares only the wire format)
        │ WebSocket
        ▼
 [1] transport/feed_client.py        FeedClient.run()         one connection; reconnects with backoff + jitter
        │ raw text
        ▼
 [2] handlers/tick_handler.py        TickHandler.handle()     decode JSON, validate fields ── invalid: counted, dropped
        │ mappers/tick_mapper.py      dict -> Tick
        ▼
 [3] services/market_data_service.py MarketDataService.process()
        ├─ services/duplicate_filter.py   is_duplicate()   ── duplicate: counted, dropped
        ├─ services/tick_distributor.py   publish()        ──▶ strategies/ (own task + own bounded queue each)
        └─ services/candle_aggregator.py  add()            ──▶ completed candles
        ▼
 [4] repositories/candle_repository.py  save()            queued; written to CSV in a worker thread
        │ mappers/candle_mapper.py      Candle -> CSV row
        ▼
 output/candles.csv
```
Steps [1] to [3] are synchronous and never await, so reading the socket is never held up.
The only slow work, writing to disk, happens in the repository's background task.

### Component responsibilities

| Layer | File | Class / function | Responsibility |
|---|---|---|---|
| [1] | `transport/feed_client.py` | `FeedClient` | The single upstream connection; subscribe; reconnect policy |
| [2] | `handlers/tick_handler.py` | `TickHandler`, `decode`, `validate` | Reject invalid messages; turn valid ones into `Tick` |
| [3] | `services/market_data_service.py` | `MarketDataService` | The flow for one tick: dedup → distribute → aggregate → save |
| [3] | `services/duplicate_filter.py` | `DuplicateFilter` | Drop replays; memory bounded by exchange time |
| [3] | `services/tick_distributor.py` | `TickDistributor`, `Subscription` | Instrument-indexed fan-out; per-strategy bounded queues; drop-oldest |
| [3] | `services/candle_aggregator.py` | `CandleAggregator` | One-minute OHLC; event-time watermark |
| [4] | `repositories/candle_repository.py` | `CandleRepository` (interface), `CsvCandleRepository` | CSV schema, append, flush, fsync on close |
| — | `mappers/` | `tick_mapper`, `candle_mapper` | dict → `Tick`; `Candle` → CSV row |
| — | `strategies/` | `Strategy`, `MovingAverageCrossStrategy` | Subscribers: one task per strategy; sample SMA strategy |
| — | `publisher/` | `FeedPublisher`, `TickGenerator`, `ExchangeClock` | Local WebSocket feed with fault injection |
| wiring | `app.py` | `MarketDataApp` | Builds the layers; startup and shutdown order |

### Tick handling rules
Invalid, duplicate, out-of-order and boundary ticks follow the rules in
[Interpretations and assumptions](#7-interpretations-and-assumptions).

### When is a candle complete?
Using the consumer's clock would break the "exchange timestamps" rule, and closing a minute
on the first tick of the next one would cut off slightly-late ticks. Instead the aggregator
uses an **event-time watermark**:

```
watermark = newest exchange timestamp seen (any instrument) - allowed lateness
a candle is final once its interval end <= watermark
```

The watermark is shared across instruments because they share one exchange clock. So a
quiet instrument's candle still closes on time, driven by the others' ticks. On shutdown the
remaining open candles are written too; the last one may be partial, and the log says so.

### Graceful shutdown (Ctrl+C / SIGTERM), in `app.py`
1. Stop the transport, so no new ticks arrive.
2. `service.flush()` saves the still-open candles.
3. `repository.close()` drains its queue, then flushes, fsyncs and closes the file.
4. Stop the strategy tasks.

On Windows, where `asyncio` has no signal handlers, Ctrl+C cancels the main task and the
same `finally` block runs.

---

## 6. Order executor module

### Flow of one action
```
 producer (demo.py)
        │ executor.place("ord-1", "INFY", BUY, 10, 1500)
        ▼
 [1] api/order_executor.py           OrderExecutor.place()      packs a PlaceRequest; nothing else
        │ domain/requests.py PlaceRequest
        ▼
 [2] handlers/order_handler.py       OrderHandler.place()       validate fields; check order state ── invalid: error, costs nothing
        ├─ [4] repositories/order_repository.py   add / get_state / set_state
        │ mappers/action_mapper.py   request -> OrderAction
        ▼
 [3] services/dispatch_service.py    DispatchService.submit()   bounded FIFO queue; returns a future at once
        │   dispatcher loop (one task):
        │     services/rate_limiter.py   acquire()   wait for a permit (10 per rolling second)
        ▼     then immediately, no await in between:
 gateways/simulated_exchange.py      SimulatedExchange.send()   records the action, acks after latency
        ▼
 [4] repositories/action_log_repository.py   record()          one CSV row per action
        ▼
 output/exchange_actions.csv
```

### Component responsibilities

| Layer | File | Class / function | Responsibility |
|---|---|---|---|
| [1] | `api/order_executor.py` | `OrderExecutor` | Public methods `place` / `modify` / `cancel`, `start` / `close` |
| [2] | `handlers/order_handler.py` | `OrderHandler` | Field validation; order-state rules; withdraw an unsent order on cancel |
| [3] | `services/dispatch_service.py` | `DispatchService` | The queue and the single dispatcher; permit → send; resolves results |
| [3] | `services/rate_limiter.py` | `SlidingWindowRateLimiter` | Strict "at most N in any rolling window"; fair FIFO; exact sleeps |
| [4] | `repositories/order_repository.py` | `OrderRepository` | Current state of each order |
| [4] | `repositories/action_log_repository.py` | `CsvActionLogRepository` | CSV log of every received action |
| gateway | `gateways/exchange_gateway.py` | `ExchangeGateway` (interface) | What the dispatcher needs from an exchange |
| gateway | `gateways/simulated_exchange.py` | `SimulatedExchange` | Records each action and its timestamp; simulated ack latency |
| — | `domain/requests.py`, `mappers/action_mapper.py` | requests, `to_action`, `to_csv_row` | Request objects; request → action; action → CSV row |
| wiring | `app.py` | `build_executor(config)` | Builds the layers bottom-up |
| — | `demo.py`, `verification.py` | | Concurrent producers; rolling-window check of the CSV |

### Using it
```python
from order_executor.app import build_executor
from order_executor.config import ExecutorConfig

async with build_executor(ExecutorConfig()) as executor:
    placed = await executor.place("ord-1", "INFY", Side.BUY, quantity=10, price=Decimal("1500"))
    modified = await executor.modify("ord-1", price=Decimal("1499.5"))
    result = await placed                # ActionResult(outcome=SENT, queued_for_s=...)
```
Each method returns as soon as the action is **queued**. The returned future resolves when
the exchange acknowledges it. Producers never block on the rate limit; they block only if
the queue is full.

### Order states (local)
```
PENDING_NEW ──PLACE sent──▶ LIVE ──cancel──▶ CANCEL_PENDING ──CANCEL sent──▶ CANCELLED
     │                                                                          ▲
     └────── cancel while the PLACE is still queued: withdraw everything locally ┘
```
* Bad fields, a reused order id, or modifying or cancelling an unknown or cancelled order
  fail **immediately** in the handler, before anything is queued, so they never cost
  rate-limit budget.
* **Cancel before send:** if the PLACE is still waiting in our queue, the order never needs to
  reach the exchange. The PLACE, any queued MODIFYs and the CANCEL are all dropped (outcomes
  `WITHDRAWN` / `CANCELLED_LOCALLY`). That saves at least 2 actions exactly when the queue is
  busiest.

---

## 7. Interpretations and assumptions

Where the brief leaves room for interpretation, these are the decisions taken:

**Market data**
| Question | Decision |
|---|---|
| What is a duplicate tick? | Identical `(instrument, timestamp, ltp, ltq)`. The feed has no trade id, so this is the only safe definition. Genuine trades identical to the millisecond would merge; that is the accepted cost. |
| What happens to out-of-order ticks? | Accepted if within the lateness window (default 2 s of exchange time); open and close follow timestamps, not arrival order. Ticks for a candle already written are dropped and counted, never back-patched into the CSV. |
| When is a candle "completed"? | When the exchange-time watermark (newest timestamp minus lateness) passes the end of its minute. On shutdown, open candles are written as well; the last one may be partial. |
| Empty minutes? | No candle; no prices are invented. |
| Which clock defines the minute? | Only the tick's exchange timestamp, normalised to UTC. Interval start in the CSV is UTC. |
| Invalid messages? | Rejected, counted and logged at debug level; the connection stays up. |
| Slow strategy? | Its own queue drops its oldest ticks; the feed and the other strategies are unaffected. |
| Feed subscription? | Strategies declare instruments; the consumer subscribes once upstream for the union. |
| CSV file across restarts? | Appended to; the header is written only once. |

**Order executor**
| Question | Decision |
|---|---|
| What counts towards the limit? | Every action sent to the exchange: placements, modifications and cancellations, in one shared budget. |
| What does "rolling one-second window" mean precisely? | No half-open interval `[t, t + 1 s)` may contain more than 10 dispatches, as recorded by the exchange. Verified from the exchange's CSV. |
| What happens to actions above the limit? | They wait in a FIFO queue and go out in the next window(s). None are dropped or rejected for rate reasons. |
| Are invalid actions sent? | No. Modify/cancel of an unknown or cancelled order and duplicate order ids are rejected locally and cost no budget. |
| Cancel of an order not yet sent? | Withdrawn locally: neither the placement nor the cancel goes to the exchange. |
| What does the exchange do? | Only records each request with a timestamp (as the brief says) and acknowledges after a simulated latency. It doesn't validate or match orders. |
| Order ids? | Supplied by the caller (like a client order id), so a producer can modify or cancel without waiting. |
| Priorities? | None: strict FIFO, which also keeps each order's actions in order. Letting cancels jump the queue is listed as an extension. |

---

## 8. Design decisions

### Market data
* **asyncio, one thread.** The work is I/O-bound (a socket and a file). A single event loop
  needs no locks: every component that mutates shared state does so without `await`, so each
  update is atomic with respect to other tasks.
* **The hot path never awaits.** Message handling (parse, deduplicate, fan out, aggregate) is
  synchronous, O(1) per tick plus O(number of subscribers), and touches no I/O. Disk writes
  go through a queue to a writer task that uses a worker thread. Strategies run in their own
  tasks. Nothing slow can hold up reading the socket.
* **One upstream connection.** The consumer subscribes once for the union of all instruments
  needed by candles and strategies. More strategies means more in-memory queues, not more
  connections.
* **Per-strategy bounded queues, drop-oldest.** A strategy that falls behind loses its oldest
  ticks (counted), keeps receiving the newest, and can't slow down the feed or other
  strategies. Blocking would let one slow strategy stall everyone; unbounded queues would let
  it exhaust memory. A strategy that needs every tick should be given a larger capacity.
* **Zero-copy fan-out.** Ticks are frozen dataclasses, so every subscriber gets the same object
  safely.
* **Exact money.** Prices are parsed from JSON text directly into `Decimal`
  (`json.loads(parse_float=Decimal)`), never through a binary float.
* **Event-time watermark** for candle completion (see above): correct with out-of-order data
  and independent of the consumer's clock.
* **Reconnect with exponential backoff and full jitter** (0.2 s doubling to 5 s, randomised),
  reset after each successful connection.
* **The publisher uses `websockets.broadcast`**, which never awaits, so one slow client can't
  hold up the others.

### Order executor
* **Sliding-window log, not a token bucket.** The rule is "at most 10 in *any* rolling second".
  A token bucket (capacity 10, refill 10/s) lets 10 actions go at t=0.0 and almost 10 more at
  t=0.99, about 20 in one rolling second. A fixed per-second counter has the same boundary
  problem. The log keeps the last 10 permit times and grants a new one only when the oldest is
  at least one window old. That makes the limit hold by construction, with O(10) memory.
* **One queue and one dispatcher for all action types.** Placements, modifications and
  cancellations take permits from the same limiter, so they share the budget by
  construction. A single dispatcher also guarantees each order's actions reach the exchange
  in submission order (PLACE → MODIFY → CANCEL), which several dispatchers could break. One is
  enough because the exchange limit, not our code, is the bottleneck.
* **The dispatcher never waits for acknowledgements.** It sends and moves on, so a slow
  exchange doesn't reduce throughput (tested with 500 ms acks).
* **The limiter is safe on its own under concurrency.** An `asyncio.Lock` (FIFO) serialises
  callers, so two callers can never see the same free slot. It stays correct even if more
  dispatchers are added.
* **No polling.** A caller that must wait sleeps exactly until the oldest permit leaves the
  window, then re-checks (the event loop can wake a fraction early).
* **Permit and send are adjacent.** There is no `await` between `limiter.acquire()` returning
  and `exchange.send()` recording the action, so the time the limiter counts and the time the
  exchange records are microseconds apart.
* **Clock: `time.perf_counter`.** It's monotonic (immune to NTP or daylight-saving jumps) and
  high-resolution on every platform. On Windows before Python 3.13, `time.monotonic` only
  advances every ~15.6 ms, too coarse to enforce a rolling second exactly.
* **Safety margin (default 2 ms).** The limiter window is 1.002 s. A permit is counted at
  time *g*, but the exchange records the action at *g + δ*, and δ varies slightly (scheduling,
  GC). If the margin exceeds the variation in δ, any actions the exchange sees within one
  second were granted within 1.002 s, so there can't be 11 of them. The cost is 0.2% of
  throughput. With a real network the margin should cover network jitter, so it is
  configurable (`--safety-margin-ms`).
* **Backpressure.** The queue is bounded (10,000 by default). If producers outrun the limit
  for long enough to fill it, `place()` waits instead of growing memory without limit.
* **Shutdown.** `close()` stops accepting new actions, dispatches everything already queued
  (still within the limit), waits for the acks, then closes the CSV.
* **Simulated exchange writes each row inline and flushes.** At most 10 rows per second, so
  the cost is negligible, and the log stays complete even if the process dies.

---

## 9. Performance considerations

* **Market data hot path:** parsing, deduplication (a set lookup plus a heap push), routing (a
  dict lookup) and candle update are each O(1); fan-out is O(subscribers of that instrument)
  with no copying. Measured on a laptop (Apple Silicon, Python 3.12): the full per-message path
  (parse → dedup → fan-out to 2 strategies → candle update) costs about **4 µs**, roughly
  **235,000 messages/s** on one core, far above any single instrument feed. (Benchmark: 100,000
  generated ticks fed straight into `TickHandler.handle`.)
* **Memory is bounded everywhere:** per-strategy queues (capacity), the dedup set (time-based
  expiry), open candles (only minutes inside the lateness window), the candle queue (at most
  one batch per instrument per minute), and the executor queue (capacity).
* **Disk:** candle rows are batched per completed minute and written off the event loop;
  each batch is flushed, and the file is fsync'ed once at close rather than per row.
* **Order executor throughput** equals the limit: 150 actions take 14.15 s against a
  theoretical minimum of 14.0 s. The limiter is O(1) per permit; dispatch is O(1) per action.
* Ways to scale beyond one process are listed in [How to scale](#10-how-to-scale).

---

## 10. How to scale

Because each external dependency sits behind one class in one layer, scaling means
replacing that class and changing one line in `app.py`:

| Need | Change | Untouched |
|---|---|---|
| Consume from Kafka / a vendor feed instead of WebSocket | new class in `market_data/transport/` | handlers, services, repositories |
| Store candles in SQLite / Parquet / a database | new class implementing `CandleRepository` | everything above it |
| More or heavier strategies | add a `Strategy`; or run strategies in other processes and make `TickDistributor` publish to a message bus | transport, handler, candles |
| Trade on a real exchange | new class implementing `ExchangeGateway` (`open` / `send` / `close`) | API, handler, dispatcher, limiter |
| Several executor processes sharing one exchange key | move the limiter's log of permit times to a shared store with an atomic check-and-add (e.g. a Redis Lua script); the `acquire()` interface stays the same | everything else |
| Survive restarts | back `OrderRepository` with SQLite | handler, dispatcher |
| Expose the executor over HTTP | put a thin web layer on top of `api/order_executor.py` | everything below it |
| Cancels before new orders when busy | priority queue inside `DispatchService` | API, handler, limiter |

---

## 11. Project layout
```
market_data/
  __main__.py              CLI: publisher | consumer | demo
  config.py                MarketDataConfig
  app.py                   wiring: builds the layers, startup and shutdown
  transport/     [1]       feed_client.py
  handlers/      [2]       tick_handler.py
  services/      [3]       market_data_service.py, duplicate_filter.py,
                           tick_distributor.py, candle_aggregator.py
  repositories/  [4]       candle_repository.py
  mappers/                 tick_mapper.py, candle_mapper.py
  domain/                  models.py, errors.py
  strategies/              base.py, moving_average.py         (subscribers)
  publisher/               feed_server.py, tick_generator.py  (local exchange feed)
order_executor/
  __main__.py              CLI
  config.py                ExecutorConfig
  app.py                   wiring: build_executor()
  demo.py                  concurrent producers + report
  verification.py          rolling-window check of the exchange CSV
  api/           [1]       order_executor.py
  handlers/      [2]       order_handler.py
  services/      [3]       dispatch_service.py, rate_limiter.py
  repositories/  [4]       order_repository.py, action_log_repository.py
  gateways/                exchange_gateway.py (interface), simulated_exchange.py
  mappers/                 action_mapper.py
  domain/                  models.py, requests.py, errors.py
tests/
  market_data/             handler, aggregator, distributor + dedup, repository, end to end
  order_executor/          rate limiter, executor
  test_layering.py         enforces the layer rules
requirements.txt           runtime (pinned)
requirements-dev.txt       + pytest (pinned)
```
