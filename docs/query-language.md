# Query Language

The engine supports a SQL-like query language for scanning, aggregating, and subscribing to orderbook data.

## Grammar (EBNF)

```
query       = select_query | subscribe_query ;
select_query = "SELECT" select_list "FROM" symbol_ref
               [ "WHERE" where_clause ]
               [ "GROUP" "BY" bucket ]
               [ "LIMIT" integer ] ;
bucket      = "TIME_BUCKET" "(" integer unit ")" [ "ROLLING" integer unit ] ;
unit        = "ns" | "us" | "ms" | "s" | "m" | "h" | "d" ;
subscribe_query = "SUBSCRIBE" select_list "FROM" symbol_ref
                  [ "WHERE" where_clause ] ;

select_list = "*" | column { "," column } ;
column      = identifier | agg_call ;
agg_call    = identifier "(" [ agg_args ] ")" ;
agg_args    = side | "*" | identifier | [ side "," ] integer [ "," integer ] ;
side        = "bid" | "ask" ;
series      = "bid" | "ask" | "mid" | "spread" ;   (* of OPEN, HIGH, LOW, CLOSE, TWAP *)

symbol_ref  = "'" symbol_name "'" "." "'" exchange_name "'" ;

where_clause = condition { "AND" condition } ;
condition    = "timestamp" range
             | "price" range
             | "side" range
             | "level" range
             | "AT" integer ;
range        = "BETWEEN" integer "AND" integer
             | comparison integer ;
comparison   = "=" | "<" | "<=" | ">" | ">=" ;
```

A dot in a quoted symbol is part of the name. `FROM 'BRK.B'.'EX'` is valid
in both `SELECT` and `SUBSCRIBE`. A dot inside the exchange literal is a parse error.

## SELECT Queries

### Scan all rows

```sql
SELECT * FROM 'BTC-USD'.'BINANCE'
  WHERE timestamp BETWEEN 0 AND 9999999999999999999
```

### Scan with time range

```sql
SELECT price, quantity FROM 'BTC-USD'.'BINANCE'
  WHERE timestamp BETWEEN 1700000000000000000 AND 1700000001000000000
```

### Scan with price filter

```sql
SELECT * FROM 'BTC-USD'.'BINANCE'
  WHERE timestamp BETWEEN 0 AND 9999999999999999999
  AND price BETWEEN 6490000 AND 6510000
```

### Conditions

`BETWEEN` includes both of its ends, and the comparisons mean what they mean in SQL: `price = 200`
is one price, and `timestamp > t` leaves `t` out - which is how to ask for what came after the last
row read. Conditions joined by `AND` narrow each other, on one column as on two: `price >= 100 AND
price <= 200` is `price BETWEEN 100 AND 200`. A range nothing satisfies - `price BETWEEN 300 AND 100`,
`price = 1 AND price = 2`, `timestamp > 18446744073709551615` - answers no rows.

```sql
SELECT * FROM 'BTC-USD'.'BINANCE'
  WHERE timestamp > 1700000000000000000
  AND price >= 6490000 AND price < 6510000
```

`side` (0 for the bids, 1 for the asks) and `level` (0 the best) are conditions as the time and
the price are, with the same rules (#200): `side = 0 AND level = 0` is the top of the bids, and a
value past the column's type - `side = 256`, `level = 65536` - does not parse rather than wrap.

The price, side and level conditions narrow what is read, not only what is answered (#47 step 2). A
segment records the range of its prices and the (side, level) pairs it holds a row of, and a segment
those prove no row of meets the conditions is not opened. A row that fails them is not built. A
segment written before these were recorded is read, whatever the conditions say. None of this
changes an answer.

Before #199 in the roadmap every comparison set one end of the range and nothing else: `=` meant
`>=`, `>` and `<` kept the value they exclude, and a second condition on a column replaced the
first instead of narrowing it - all of it answered `OK`. A subscription's conditions are read the
same way, so the same was true of what it pushed.

### With LIMIT

```sql
SELECT * FROM 'BTC-USD'.'BINANCE'
  WHERE timestamp BETWEEN 0 AND 9999999999999999999
  LIMIT 100
```

The answer is the first `n` rows the read delivers, and the read ends there: a segment after the
`n`th row is not opened (#47 step 2). `LIMIT 0` reads nothing.

A range read delivers newly sealed segments in local write order, with each segment's
rows in append order and published blocks last (#279). Out-of-order event times can
therefore change which rows a `LIMIT` selects compared with a build that read segments
by start. At a tied instant, FIRST, LAST and the book by price follow that same write
order. [Older files](upgrading.md#write-order-in-old-segments) have a separate fallback.

### Which columns come back

The ones named, in the order named. `SELECT quantity, price` answers quantity first; a column named
twice is answered twice; `SELECT *` is the seven below, in the order of the table. The response
header names them, so a client can tell what it was handed — which is the only reason narrowing a
`SELECT` is safe and narrowing a `PUSH` is not.

Two consequences worth knowing before writing a query. The server decodes only the columns it
needs (in format 2, opens only their files), so a narrower question is a cheaper one — including for a column a predicate uses but the
answer does not carry: `SELECT quantity ... WHERE price BETWEEN ...` reads `price` and does not
answer it. And the clients' `query()` reads a row **by position**, in Python and in C++, so it
accepts the seven and refuses anything narrower by name rather than misreading it. Any answer is read
by the names in its header by the Python client's `query_rows()` (#229) and the C++ client's
`query_named()` (#230).

## Aggregation Queries

Aggregation functions operate on the live SoA buffer — the current in-memory orderbook state, not
the stored segments. That has two consequences worth stating plainly, because both used to be
silently ignored:

- **A timestamp filter is refused**, not applied. There is nothing to filter: the aggregate reads
  the book as it is now. Aggregation over a time range is a separate feature (roadmap #44).
- **A price filter is refused.** Use `DEPTH_RANGE(lo, hi)`, which does what a price filter on an
  aggregate would be expected to do.
- **So are side and level conditions** (#200): a function names the side it reads in its argument,
  and how deep in its own argument where it takes one.

**A function of one side of the book names the side** - `bid` or `ask`, in any case, the expression
in the answer in lower case - so one query can answer both sides and the spread:

```sql
SELECT VWAP(bid), VWAP(ask), SPREAD(*), DEPTH_RANGE(ask, 6490000, 6510000) FROM 'BTC-USD'.'BINANCE'
```

Until #200 every one of them read the bids whatever the query said, and nothing could ask for the
asks: on a book of bids 100×5, 99×6 and asks 101×7, 102×8, `MAX(price)` answered 100, `DEPTH(101)`
answered 0 and `DEPTH_RANGE(99, 102)` 11 of the 26 in the range. The spellings that meant the bids -
`SUM(quantity)`, `SUM(*)`, `AVG(price)`, `VWAP(*)`, `CUMULATIVE_VOLUME(n)` and the rest - are refused
with `AGG_NEEDS_SIDE`, which names the spelling to use, rather than answered with a number whose
meaning changed.

### Available functions

| Function | Reads | Description | Scale |
|----------|-------|-------------|-------|
| `SUM(bid)`, `SUM(ask)` | the side named | Sum of the side's quantities | raw |
| `AVG(bid)`, `AVG(ask)` | the side named | Average of the side's prices, truncated | raw |
| `MIN(bid)`, `MIN(ask)` | the side named | Lowest price of the side | raw |
| `MAX(bid)`, `MAX(ask)` | the side named | Highest price of the side | raw |
| `VWAP(bid)`, `VWAP(ask)` | the side named | The side's prices weighted by their quantities | × 10⁶ |
| `CUMULATIVE_VOLUME(bid, n)`, `(ask, n)` | the side named | Sum of the side's quantities over its first n levels | raw |
| `SPREAD(*)` | both | Best ask − best bid | raw |
| `MID_PRICE(*)` | both | (best ask + best bid) / 2 | × 10⁶ |
| `IMBALANCE(n)` | both | (bid_vol − ask_vol) / (bid_vol + ask_vol) over n levels | × 10⁹ |
| `DEPTH(price)`, `DEPTH(bid, price)`, `DEPTH(ask, price)` | both, or the side named | Quantity at exactly that price | raw |
| `DEPTH_RANGE(lo, hi)`, `DEPTH_RANGE(bid, lo, hi)`, `DEPTH_RANGE(ask, lo, hi)` | both, or the side named | Sum of quantities for levels priced in [lo, hi] | raw |

Function names are case-insensitive. The scale column is not documentation you have to remember —
every response carries the scale with the value.

### Example

```sql
SELECT SPREAD(*), MID_PRICE(*), IMBALANCE(10) FROM 'BTC-USD'.'BINANCE'
```

### Response format

Aggregates use their own response shape: one row per requested expression, three columns.

```
OK
name	value	scale
SPREAD(*)	1000	1
MID_PRICE(*)	100500000000	1000000
IMBALANCE(10)	250000000	1000000000

```

Divide `value` by `scale` to get natural units — 100500000000 / 10⁶ = 100500. The values are integers
on the wire, so nothing is rounded on the way out.

`value` is `NULL` when there was nothing to aggregate: a spread on a book with only one side is
absent, and reporting it as `0` would read as a market with no spread at all. Clients expose this as
`None` (Python `AggValue.value`) or `AggEntry::empty` (C++).

The header is what distinguishes the two response shapes. A client that asks for aggregates through
the row API gets an error naming the right method rather than a misparsed row:

```python
aggs = engine.query_agg("BTC-USD", "BINANCE", "SPREAD(*)", "MID_PRICE(*)")
aggs["MID_PRICE(*)"].real     # 100500.0, already divided by the scale
aggs["SPREAD(*)"].is_empty    # False
```

### Refusals

| Error | Meaning |
|-------|---------|
| `AGG_WITH_COLUMNS` | Aggregates mixed with plain columns (`SELECT price, SPREAD(*)`): the column would have to be dropped. For aggregates of rows over time, see [Time buckets](#time-buckets) |
| `AGG_TIME_FILTER` | A timestamp predicate, or `AT`, combined with an aggregate |
| `AGG_PRICE_FILTER` | A price predicate combined with an aggregate; use `DEPTH_RANGE(lo, hi)` |
| `AGG_SIDE_FILTER`, `AGG_LEVEL_FILTER` | A side or level condition combined with an aggregate: name the side in the function, `VWAP(bid)` |
| `AGG_NEEDS_SIDE` | A function of one side that names none - `SUM(quantity)`, `VWAP(*)`, `CUMULATIVE_VOLUME(5)`: write `SUM(bid)`, `VWAP(ask)`, `CUMULATIVE_VOLUME(bid, 5)` |
| `AGG_NEEDS_BUCKET` | `COUNT`, `FIRST` or `LAST` without `GROUP BY`: they aggregate a time bucket's rows, and the live book has none. And `OPEN`, `HIGH`, `LOW`, `CLOSE`, `TWAP`, which read a series through a bucket |
| `OB_ERR_PARSE: undefined aggregation function` | Unknown function name |

## Time buckets

Aggregates over the **stored rows** of each interval, rather than over the live book (#44):

```sql
-- One-minute bars of the best bid
SELECT FIRST(price), MAX(price), MIN(price), LAST(price), COUNT(*)
FROM 'BTC-USD'.'BINANCE'
WHERE side = 0 AND level = 0
GROUP BY TIME_BUCKET(1m)

-- Updates a second, and the volume-weighted price of each, over an hour
SELECT COUNT(*), VWAP(price) FROM 'BTC-USD'.'BINANCE'
WHERE timestamp BETWEEN 1700000000000000000 AND 1700003600000000000
GROUP BY TIME_BUCKET(1s)
```

- **The interval** is a positive integer and a unit, `ns`, `us`, `ms`, `s`, `m`, `h` or `d` (a day is
  86 400 s), at most 366 d. `1m` and `1 m` read the same; units are lower case.
- **A bucket** is `t - (t mod interval)` of each row's event time: on the Unix epoch, in UTC, the
  same for every query of that interval. Only buckets holding a row that meets the conditions are
  answered, in time order - unless the query asks for a series, which answers every bucket of its
  range ([below](#series-of-the-book)); `LIMIT n` answers the first `n`.
- **The conditions narrow the rows** - time, price, side, level - instead of being refused as they
  are beside a function of the live book. `AT` and `GROUP BY` are not one query.
- Rows are what a `SELECT` reads, so a row is in a bucket once it has been flushed, as it is in a
  `SELECT`.

| Function | Of | Value |
|---|---|---|
| `COUNT(*)` | - | the rows in the bucket |
| `FIRST(c)`, `LAST(c)` | `price`, `quantity` | of the row with the earliest, the latest event time; a tie goes to the row stored first for `FIRST` and last for `LAST`, as in a snapshot |
| `MIN(c)`, `MAX(c)` | `price`, `quantity` | |
| `SUM(quantity)` | `quantity` | |
| `AVG(c)` | `price`, `quantity` | scaled by 10^6 |
| `VWAP(price)` | `price`, weighted by `quantity` | Σ(price × quantity) / Σ quantity, scaled by 10^6; `NULL` when every row of the bucket has quantity 0 |

The same function names mean something else without `GROUP BY` - `SUM(bid)` is the live book's -
and a side is chosen with `WHERE side = 0`, not in the argument. Sums are kept in 128 bits; a value
that does not fit a 64-bit integer once scaled is refused, not wrapped.

### Series of the book

`OPEN`, `HIGH`, `LOW`, `CLOSE` and `TWAP` read a **series** - a value of the book at every instant -
rather than the rows of the bucket (#44, step 2):

```sql
-- One-minute bars of the mid, and the time-weighted spread, over an hour
SELECT OPEN(mid), HIGH(mid), LOW(mid), CLOSE(mid), TWAP(spread)
FROM 'BTC-USD'.'BINANCE'
WHERE timestamp BETWEEN 1700000000000000000 AND 1700003599999999999
GROUP BY TIME_BUCKET(1m)
```

- **The series** are read from the best price of each side of the book at each instant - the book
  `WHERE AT` answers, by price (#233). `bid` and `ask` are those prices, `mid` is (bid + ask) / 2 at
  `MID_PRICE`'s scale of 10^6, `spread` is ask - bid. A series changes only at an instant holding a
  row, once every row of that instant is applied, so a price set and removed at one instant is in
  force at no instant. `mid` and `spread` have a value once both sides hold a price.
- **Every bucket of the range is answered**, one without rows carrying what was in force. The range
  is the time conditions'; an end without one is the symbol's first or last stored row. The first and
  the last bucket's windows are cut to the range, so `OPEN` of the first is the value at the range's
  start - from the book before it, when its rows are older.
- **Values.** `OPEN` is the value in force at the window's first instant and `CLOSE` at its last;
  `HIGH` and `LOW` are the highest and the lowest in force at any instant of it; `TWAP` is the
  time-weighted average over the part of the window in which the series has a value, scaled by
  10^6. `NULL` where there is none: at that instant for `OPEN` and `CLOSE`, through the whole window
  for the other three.
- **Beside a series** the rows' aggregates are answered for every bucket too: `COUNT(*)` is 0 in a
  bucket without rows, and the others are `NULL`. A condition on price, side or level beside a series
  is refused (`SERIES_FILTER`): a series reads the best price of both sides whatever it says.
  `LIMIT n` answers the first `n` buckets and stops reading there.
- **What it reads**: the best price of each side through the range.
  - **Where best tracks cover the range** (#243), it reads their entries: one a change of the best
    price, and no row. A track is written beside each book summary. It holds the best of each side
    after every instant at which it changed, from the summary before it to its own.
  - **Elsewhere it reads the rows in time order** and applies them by price. That means before the
    first track, after the last one (at most the rows since the newest summary) and in the span of a
    track whose file does not read back. Each segment's rows are sorted and merged as the segments
    come, so what is held at once follows how segments overlap in time, not the length of the range.
  - **The book those rows start from** is the summary a track ends at, or the book just before the
    range by price: the newest summary before it and the rows after that (#233).

| Function | Value | Scale |
|---|---|---|
| `OPEN(s)`, `CLOSE(s)` | in force at the window's first, its last instant | the series': 10^6 for `mid`, 1 for the others |
| `HIGH(s)`, `LOW(s)` | the highest, the lowest in force at any instant of the window | the series' |
| `TWAP(s)` | Σ value × time it held / Σ time with a value | 10^6 |

### Rolling windows

`ROLLING <window>` after `TIME_BUCKET(<step>)` answers each bucket with the aggregates of the window
that **ends with it**, rather than of the bucket alone (#44, step 3):

```sql
-- Every minute, the volume and the volume-weighted price of the last fifteen
SELECT SUM(quantity), VWAP(price) FROM 'BTC-USD'.'BINANCE'
WHERE timestamp BETWEEN 1700000000000000000 AND 1700003599999999999
GROUP BY TIME_BUCKET(1m) ROLLING 15m

-- Every five minutes, the highest bid and the time-weighted mid of the last hour
SELECT HIGH(bid), TWAP(mid) FROM 'BTC-USD'.'BINANCE'
GROUP BY TIME_BUCKET(5m) ROLLING 1h
```

- **The window** is written as an interval is, and is a whole number of buckets, at most 10 000 of
  them and 366 d. The bucket starting at `b` answers `[b + step - window, b + step)`: itself and the
  buckets before it.
- **Every bucket of the range is answered**, as beside a series, and the range is decided the same
  way. The windows of the first buckets **reach back before the range**: their rows, and the book
  for a series, are read from before it, so the first bucket's window is as wide as every other. A
  window that ends past the range is cut at its end.
- **Each aggregate is what a bucket as wide as the window would answer** for the same stretch, the
  rows' and the series' alike. A window that starts on a multiple of its own width is exactly the
  `TIME_BUCKET(<window>)` bucket starting there. A window without rows answers `COUNT(*)` 0 and
  `NULL` for the rows' other aggregates.
- **The ceiling** (`--max-query-buckets`) counts the buckets answered and the ones before them that
  the first window reaches back to, and the query is refused before anything is read. `LIMIT n`
  answers the first `n` buckets. The window is kept as it slides over two stacks of bucket states,
  so its cost per bucket does not grow with the window.

### Response format

```
OK
bucket_ns	COUNT(*)/1	FIRST(price)/1	VWAP(price)/1000000
1700000040000000000	42	100	100454545
1700000100000000000	17	101	NULL

```

The first column is each bucket's start. Every other column names its aggregate as the query wrote
it and, after the last `/`, its scale: divide by it for the natural value. The scale depends only on
the function, so it is in the header, written before the first row; a query with no bucket answers
the header alone. The Python client's `query_buckets(sql)` returns `Bucket(start_ns, values)` with
an `AggValue` per aggregate (`.real` divides by the scale), the C++ client's `query_buckets(sql)`
`BucketRow`s; `query()` refuses this shape by name. The local library (`ob_query`) refuses
`GROUP BY`: its rows are the seven columns.

### Refusals

| Error | Meaning |
|-------|---------|
| `Parse error ... interval` | An interval that is zero, negative, without a unit, in a unit not listed, or past 366 d - said where it stands |
| `Parse error ... window` | A `ROLLING` window that is not an interval, not a whole number of buckets (`90s` of `1m`), wider than 10 000 of them, or without `GROUP BY TIME_BUCKET(...)` before it |
| `Parse error ... is not one` | A column or `*` in the list of a `GROUP BY` query, which answers aggregates of each bucket |
| `Parse error ... aggregates the live book` | `SPREAD`, `DEPTH` and the other functions of the live book under `GROUP BY` |
| `Parse error ... takes` | A function given a column it does not aggregate - `COUNT(price)`, `SUM(price)`, `VWAP(quantity)` - or a side, `SUM(bid)`, which a bucket takes from `WHERE side = …` |
| `Parse error ... bid, ask, mid or spread` | A series function given anything else - `OPEN(price)`, `TWAP(*)` |
| `SERIES_FILTER` | A condition on price, side or level beside a series, which reads the best price of both sides whatever it says: ask the rows' aggregates it would narrow in a query of their own |
| `BUCKETS_TOO_MANY` | The answer would have more buckets than the server allows (`--max-query-buckets`, 100 000 by default): narrow the time range or widen the interval. Refused rather than cut short. Beside a series every bucket of the range counts, so it is known - and refused - before anything is read; with `ROLLING`, so do the buckets the first window reaches back to |
| `BUCKET_OVERFLOW` | An aggregate of one bucket that does not fit a 64-bit integer, named with the bucket |

## SNAPSHOT Queries

Reconstruct the orderbook state at a specific timestamp:

```sql
SELECT * FROM 'BTC-USD'.'BINANCE' WHERE AT 1700000000000000000
```

The answer is **the book by price** at that instant (#233): every row at or before it applied in
event-time order, each setting its price's quantity, a quantity of 0 removing the price - how the live
book applies an update, so for writes in time order it is the book `BOOK` answered then. Two rows of
one price at one instant resolve to the one written later. Each row of the answer is the one that set
its price last, and its `level` is its position in the book. The best 1000 prices of each side come,
bids first, then asks, each from the best - the order `BOOK` answers in - so `LIMIT n` keeps the first
`n` of them. It answers the columns it names, like any row query (`SELECT price, quantity … WHERE
AT …`), and reads the columnar store, so a row the flush tick has not yet written is not in it.

It starts from the newest **book summary** at or before the instant - the book by price as of one
time, written beside the segments every 65 536 rows of the symbol, more for a deep book - and applies
only the rows after it, so its cost follows the rows since that summary, not the length of the
history. A row that arrives later with a time at or before a summary's removes that summary first.

**Until #233 it read the latest row of each level**, the level being the row's position in the update
that wrote it. That is the live book only for a writer that sends a side's levels best first and the
prices that left after them. History written otherwise reads differently now: a writer of a side's
top levels without removals leaves the prices that dropped out in the book, as the live book always
had them. `MREPLACE` sends a side whole ([Wire protocol](protocol.md#commands)).

A price condition keeps the levels of that book priced within it - `WHERE AT t AND price BETWEEN lo
AND hi` is the book at `t` inside a band - and it is applied to the book, so a level whose latest
price is outside the band is left out even when an earlier row of it was inside. Side and level
conditions keep that side and those levels of it the same way (#200): `AT t AND level = 0` is the
best bid and the best ask at `t`. `LIMIT` counts the
levels answered. A timestamp condition beside `AT` is refused with `SNAPSHOT_TIME_FILTER`, since `AT`
names the moment, and a second `AT` does not parse. Before #199 the price and the timestamp
conditions were accepted and ignored, and a second `AT` replaced the first.

Two things this answered differently before, and both are fixed (#167, #168 in the roadmap): over
the wire, from #139 on, it answered `OK` with an empty header and empty rows; and it kept the last
row a scan *delivered* rather than the latest, so a correction for an earlier instant that arrived
later — a client's own event time, a mesh peer's backlog — replaced the book it came after. Its order
was a hash map's.

## SUBSCRIBE Queries

Register a streaming callback that fires on every matching delta update:

```sql
SUBSCRIBE price FROM 'BTC-USD'.'BINANCE'
  WHERE price BETWEEN 6490000 AND 6510000
```

A subscription takes timestamp, price, side and level conditions as a `SELECT` does (see
Conditions above).
`AT` is refused: it names a moment of the stored book, and a subscription is what is written from
now on. It used to be accepted and dropped, which subscribed to every row.

### Over the wire

Send the same statement as a command and the server pushes matching rows to that connection until
the subscription is cancelled or the connection closes:

```
C: SUBSCRIBE * FROM 'BTC-USD'.'BINANCE'
S: OK SUB 1

S: PUSH 1	1756640400000000000	7845812	1500	3	0	0	91823
S: PUSH 1	1756640400000000123	7845813	900	1	0	0	91824

C: UNSUBSCRIBE 1
S: OK 1
```

`PUSH <id>` is followed by **all seven columns, in the order of the table below**, tab separated —
the same shape as `SELECT *`, and the same shape whatever select list the `SUBSCRIBE` named. A
`PUSH` line carries no header, so a narrowed push would change what field 2 means with no signal at
all; announcing the columns in `OK SUB <id>` is the fix and it is a protocol change. The server logs
once per subscription when a list was named and ignored. A client that already parses `SELECT *`
output adds one branch on the prefix rather than a second format.

Five things worth knowing before writing a client:

- **A push can arrive between your command and its reply.** The protocol allows it, so a reader that
  matches on the front of its buffer has to take complete `PUSH` lines off first. The bundled Python
  client does this; a client that does not will block waiting for a reply that is already in its
  buffer.
- **A cancelled subscription may still deliver one more row**, if a notification was already running
  when the cancellation landed. Waiting for notifications to quiesce inside `UNSUBSCRIBE` would
  block one server thread on another, so the cost is pushed here instead.
- **A slow consumer is disconnected, not throttled.** Each subscription has a queue ceiling
  (`--max-subscriber-queue-bytes`, 8 MB by default — roughly 140 000 rows). Past it the session is
  closed and `ob_subscription_overflow_disconnects_total` is incremented. The queue is not discarded
  first: taking back bytes the client has partly read would truncate its input instead of
  disconnecting it.
- **`UNSUBSCRIBE` with no id cancels every subscription of that connection** and answers with the
  count. A malformed id is refused, by name, rather than widened into "all of them" (#222).
- **To join a stream under way, subscribe first, then take the book** (`BOOK`), and apply the pushes
  numbered above the book's `sequence_number`, in order. Those at or below it are in the book
  already. Nothing falls between the two: every write after `OK SUB` is pushed, and every write
  before it is in a book taken after it. The other way round loses whatever is written between the
  book and the subscription (#239). A write applied while the book was being read may be in it and
  pushed as well, and applying that push again is harmless: it sets a level to the quantity the
  level already has, or, where the book also holds a later write to that level, to an older one that
  the later write's own push then replaces. On a multi-master mesh the numbers are per origin and
  neither a push nor a book says whose a number is, so a book cannot be matched to a mesh node's
  pushes this way: resume on a primary or its replicas.

There is a limit per session (`--max-subscriptions-per-session`, 16 by default), because without one
a single connection can order an unbounded amount of work onto every other client's write path.

### Embedded

The same statement through the C API (`ob_subscribe`) or `Engine::subscribe()` delivers rows to a
callback in-process. The callback runs on the thread that performed the write — which for a
multi-master node may be the replication io thread — so it must not block. It may cancel its own
subscription: cancellation marks the entry and the removal happens later, so no lock is held across
the callback.

## Column Names

| Column | Type | Description |
|--------|------|-------------|
| `timestamp` / `timestamp_ns` | uint64 | Nanosecond Unix timestamp |
| `price` | int64 | Price in smallest sub-unit |
| `quantity` | uint64 | Quantity |
| `order_count` | uint32 | Number of orders at this level |
| `side` | uint8 | 0 = bid, 1 = ask |
| `level` | uint16 | 0-based level index (0 = best) |
| `sequence_number` | uint64 | Per-origin sequence number of the update that produced the row; last column, and 0 when unknown |

## Error Handling

- Unknown symbol/exchange: returns `OB_ERR_NOT_FOUND` with a descriptive message
- Parse errors: returns `OB_ERR_PARSE` with line number, column, and description
- `LIMIT 0`: returns an empty result set (not an error)
