# Storage Format

## Overview

The engine uses three storage layers:

1. **WAL (Write-Ahead Log)** — append-only journal for crash recovery
2. **SoA Buffer** — in-memory orderbook state (not persisted directly)
3. **Columnar Store** — time-partitioned segments on disk, every column encoded in one file (format 3)

## WAL Format

WAL files are stored in the data directory as `wal_000000.bin` — `wal_%06u.bin` with the
segment index. Alongside them sits `wal_identity`, the per-directory stream identity a
replica compares before accepting a position (#101).

Each record:

```
┌──────────────────────────────────────────────────┐
│ sequence_number  : uint64  (8 bytes)             │
│ timestamp_ns     : uint64  (8 bytes)             │
│ checksum         : uint32  (CRC32C of payload)   │
│ payload_len      : uint32  (4 bytes)             │
│ record_type      : uint8   (1=DELTA, 2=SNAPSHOT, │
│                              3=GAP, 4=ROTATE)    │
│ padding          : 3 bytes                       │
│ payload          : [payload_len bytes]            │
└──────────────────────────────────────────────────┘
```

- Records are written sequentially, never modified
- CRC32C checksum covers the payload bytes
- Replay stops at the first checksum mismatch (torn write detection)
- Rotation: when the offset reaches `--wal-rotate-bytes` (default 512 MB) a new WAL file is opened.
  The threshold is a **trigger, not a file size**: it is checked after a write, so a closed file is
  at least the threshold and may exceed it by one record. That asymmetry is why distances across
  files are measured by asking the filesystem rather than multiplying the threshold by a file count
  (#123), and the flag is refused below one maximal record and above 2 GiB — see
  `docs/operations.md`, "WAL rotation, and what frees WAL files"

## Columnar Store Layout

A segment is written in format 3 unless `segment-format = 2` or `4` says otherwise, and every
format is read, always (`docs/operations.md`, "Segment format 3"):

```
<data_dir>/
  <symbol>/
    <exchange>/
      <start_ts>_<end_ts>/
        columns.v3         The seven columns, each an encoded block with its CRC32C
        meta.json          Segment metadata, "format_version": 3 (or 4)
```

`columns.v3` is a directory and the blocks it describes: the magic `OBS3`, the row count, and for
each column its id, its block's length and the block's CRC32C, checked whenever the column is read.
A block says how it is encoded and how many values it holds, and is decoded only when that is the
segment's row count. Each column is in whichever of its candidate encodings is smallest for it:
less the column's minimum or less the value before it, divided by what the values share; packed in
Simple8b, as runs of equal values, in fixed-width blocks of 128, or each value in the bytes it
needs; and under LZ4 at a seal, or ZSTD at a merge where that saves 10% over LZ4. A seal weighs
runs as larger by half their runs per value, in percent: runs a value or two long decode several
times slower than any other packing, for the few percent they save (#223). Format 4 is the same file
with one more encoding, runs of equal values each written as its step from the run before (#250).
The layout, byte by byte, is in `include/orderbook/column_codec.hpp` and in the specs,
`smart-data-engine-workspace/specs/segment-format-v3/design.md` and `segment-format-v4/design.md`.

Format 2, which a node writes with `segment-format = 2` and every node reads:

```
<data_dir>/
  <symbol>/
    <exchange>/
      <start_ts>_<end_ts>/
        price.col          Delta+zigzag encoded int64 prices
        qty.col            Simple8b packed uint64 quantities
        ts.col             Raw uint64 timestamps
        cnt.col            Raw uint32 order counts
        side.col           Raw uint8, 0 = bid, 1 = ask
        level.col          Raw uint16 level index within the side, 0 = best
        seq.col            Delta+zigzag, then Simple8b packed sequence numbers
        meta.json          Segment metadata
```

Every field of `SnapshotRow` has a column. That was not always true: format
version 1 stored only the first four and zeroed `side`, `level_index` and
`sequence_number` on read, so any row that passed a flush came back as a bid at
level 0. If you add a field to `SnapshotRow`, add its column here too — a
structure that is wider than its format loses data silently.

`seq.col` uses both stages on purpose. Zigzag-delta turns a large absolute
sequence into a small non-negative number and tolerates a decrease, which happens
in multi-master mode when records from different nodes land in one segment.
Simple8b then bit-packs those small values. Zigzag alone costs a full 8 bytes per
row, because the codec returns one `uint64` per value regardless of magnitude.

Measured on 100,000 rows with mixed sides, 20 levels and sequential sequence
numbers:

| Column | Bytes/row | Encoding |
|--------|-----------|----------|
| `ts.col` | 8.00 | raw |
| `price.col` | 8.00 | zigzag-delta, not bit-packed |
| `cnt.col` | 4.00 | raw |
| `level.col` | 2.00 | raw |
| `qty.col` | 1.11 | Simple8b |
| `side.col` | 1.00 | raw |
| `seq.col` | **0.27** | zigzag-delta + Simple8b |
| total | 24.38 | against 48 bytes in memory |

`ts.col` and `price.col` were the two remaining candidates for bit-packing, and four columns were
raw: 23 of the 24 bytes. Format 3 encodes all seven (#219).

### meta.json

```json
{
  "format_version": 2,
  "symbol": "BTC-USD",
  "exchange": "BINANCE",
  "start_ts_ns": 1700000000000000000,
  "end_ts_ns":   1700000001000000000,
  "row_count": 5000,
  "first_price": 6490000,
  "has_raw_qty": false,
  "max_sequence_number": 41207,
  "wal_identity": 5089339406814280536,
  "wal_file_index": 0,
  "wal_byte_offset": 136
}
```

`write_order` is the order in which the local writer sealed the segment (#279).
One seal can produce several segments, each with its own rank. The counter is shared
by writers for the same data directory. Opening the existing store restores its high
water mark from indexed segments. A rank belongs to the local history of the files.
It carries no ordering guarantee between independent nodes or origins.

A merge inherits the highest rank among its inputs and preserves their write order.
The index tracks positive ranks per instrument in sorted groups of up to 64.
Each key gives the inclusive upper bound for one group. Removing an entry leaves
this bound valid. A rank can occur on both sides of a split, so an interval ending
at the bound includes any copies in the next group. Counting live ranks between the
first and last input lets a merge cross gaps from other instruments or expired files
while preserving intervening writes. Unranked segments keep their previous order and
are merged separately. No rank is added to a row or WAL record.

`max_sequence_number` is the highest sequence number in the segment — the highest, not
the last, because a batch can hold numbers from several origins. It is read at startup so
the next number handed out cannot repeat one already durable. `0` means the segment was
written before numbers were assigned, which is the truth about that data.

The last three fields answer one question during crash recovery: *is this record from the
WAL already stored?* Every row here came from a record at or before `wal_file_index` /
`wal_byte_offset`, because a flush drains all pending rows first and only then writes
segments. Recovery therefore compares positions instead of guessing from timestamps —
`end_ts_ns` is the *last* row's timestamp rather than the highest, so a timestamp
comparison is exact only while a symbol's timestamps increase, which one node guarantees
and multi-master does not.

`wal_identity` says which WAL those numbers belong to. A snapshot transfer and a shard
migration ship whole segment directories, `meta.json` included, so a received segment
carries the *sender's* position — meaningless on the receiver and dangerous if believed,
since skipping by a foreign position would drop records this node never stored. Recovery
trusts the position only when the identity matches the one in `<data_dir>/wal_identity`,
which is generated on first open and deliberately lives outside every segment directory so
that it cannot travel with one. All three are `0` in segments written before this existed;
recovery falls back to the timestamp comparison for those and says so in the log.

`format_version` is checked on read. A segment carrying a version this build does not read -
2 and 3 - is **skipped with an error**, not read partially: a missing column would otherwise
surface as zeroed fields, which is the failure mode this version exists to
prevent. The same applies to a column file that is absent or shorter than
`row_count`, and in format 3 to a block whose checksum, length or count is not what the directory
and `meta.json` say. Format 3 writes `bid_levels` and `ask_levels` without leading zeros, and reads
either form.

`min_price` and `max_price` are the lowest and the highest price of the segment's rows (#47 step 2),
written by the seal, the rollover and the merge alike. A scan with a price condition does not open a
segment whose range is disjoint from it. A segment written before them, or one whose pair does not
parse or is the wrong way round, has an unknown range and is read. A build before them reads the new
`meta.json`, whose keys it does not search for.

### Segment Rollover

A new segment is created when the timestamp of an incoming row exceeds
`active_segment_start + segment_duration_ns` (default: 1 hour).

## Compression

Format 3's encodings are above; this section is format 2's.

### Price Compression (Delta + Zigzag)

Orderbook prices are highly correlated between consecutive levels. The codec:

1. **Delta encoding** — stores the difference between consecutive prices. The first value is stored absolute.
   ```
   Input:  [65000, 64990, 64980, 64970]
   Deltas: [65000, -10, -10, -10]
   ```

2. **Zigzag encoding** — maps signed integers to unsigned (so small negatives become small positives).
   ```
   zigzag(0) = 0, zigzag(-1) = 1, zigzag(1) = 2, zigzag(-2) = 3, ...
   ```

### Volume Compression (Simple8b)

Quantities are packed using Simple8b bit-packing:

- Each 64-bit word has a 4-bit selector (16 modes) indicating how many values are packed and their bit width
- Up to 240 values per word for small integers
- Values exceeding 2⁶⁰−1 fall back to raw uint64 storage

## How column files reach the disk

With plain `write()` calls whose every result is read, and then one sync before anything claims
them - and it is worth saying plainly, because this section has said the wrong thing twice. A
segment is a directory `<symbol>/<exchange>/<start_ns>_<end_ns>/` holding `columns.v3` in format 3,
or seven column files in format 2 — `price`, `qty`, `cnt`, `ts`, `side`, `level`, `seq` — plus
`meta.json`, written last. Each is written in full by `write_file_checked()` - a `write()` loop and
a checked `close()` - when a flush completes, and read back with `std::ifstream`; there is no
in-place update and no memory mapping on this path. A write the disk refuses fails the flush and removes the directory it began.

Until #161 the writer was `std::ofstream` and nothing read the stream's state: with the disk full,
`price.col` came out zero bytes beside a complete `meta.json`, every price read back as zero, and the
flush answered `OK`. And until #160 nothing was synced: the checkpoint claiming a segment is a WAL
record, synced with the next write, so a power cut could keep the claim and lose the files -
measured, 0 of 201 rows came back. A flush now syncs its segments with one `syncfs()` on the data
directory, outside the lock writers take, before it appends the checkpoint; startup removes any
segment no surviving checkpoint vouches for and rebuilds it from the WAL. `docs/operations.md`,
"What a power cut keeps", has what that costs and what a failed sync does.

**Nothing here memory-maps a column file, and that is now a decision with a measurement behind
it rather than an accident.** There used to be an `MmapStore` in the tree — a mapped, growable
append store with its own tests and no production caller — and this section used to describe it as
how column files are stored, down to `mmap(MAP_SHARED)`, `ftruncate` and `msync(MS_SYNC)`. It was
removed under roadmap #114. The reason is the failure mode, not throughput:

**On a full filesystem a growable mapping fails with `SIGBUS`, which is a signal and not an
`errno`.** `ftruncate` extends a file *sparsely* and allocates no blocks, so it succeeds; the
allocation happens when the page is first touched, where there is no return value to check.
Measured on an 8 MB tmpfs: reserving 64 MB succeeded and left a file of 67 108 864 apparent bytes,
and writing into it died with `Bus error` — **exit 135**, with a control reserving 2 MB on the same
filesystem completing normally. There is nothing for a caller to test and nothing for
`run_thread_body()` (#112) to catch, because a signal is not an exception. With plain writes the same
disk gives `ENOSPC` from `write`, which is how #112 and #113 made a failing disk into a refusal the
client is told about, and what #161 at last made the column files report — so mapping the write
path would have reinstated process death for a full disk, in a form strictly harder to handle than
the one those items closed.

What this does **not** foreclose, in format 2: **four** of the seven column files — `ts.col`, `cnt.col`,
`side.col` and `level.col` — are raw fixed-width arrays read straight into vectors, so a mapped
*reader* could in principle skip a copy and an allocation for those. (This paragraph said three
and named three; `level.col` is a raw `uint16` array like the others and was simply missed.)
`price.col`, `qty.col` and `seq.col` are delta+zigzag and Simple8b encoded and have to be decoded
into a buffer however the bytes arrive. That is a question about a reader nobody has written and a
benchmark nobody has run; the class that was removed was an **appender**, so deleting it says
nothing either way. Format 3 has no raw column left: every block is decoded into a buffer, so a
mapped reader would save it nothing.

Since #139 there is a cheaper version of the same saving, and it is already taken: a scan is told
which columns the query needs and does not open the others at all - in format 3 it reads the one
file, and checks and decodes only the blocks of those columns. Not reading a file beats
reading it without a copy, and it applies to the encoded three as well — a query that does not ask
for the sequence number skips two of a segment's four decode passes, because `seq.col` is Simple8b
**and** zigzag-delta.

And a format-3 column decoded once is not decoded again while it is held (#220): a query's decoded
columns stay with the segment's entry in the index, within `--decoded-cache-mb` (256 MiB by
default), so the next query that asks for them reads neither the file nor its checksums. They go
with the entry - a merge that replaces the segment, retention, a drop, a snapshot install - and a
segment read once is the first to make room for another. Merges and migrations read as before, the
file whole, and hold nothing ("Decoded columns held between queries" in `docs/operations.md`).

## SoA Buffer (In-Memory)

The live orderbook state per symbol/exchange:

```
SoASide (alignas(64)):
  prices[1000]       : int64_t
  quantities[1000]   : uint64_t
  order_counts[1000] : uint32_t
  depth              : uint32_t
  version            : atomic<uint64_t>  (seqlock counter)

SoABuffer:
  bid    : SoASide
  ask    : SoASide
  sequence_number : atomic<uint64_t>
  last_timestamp_ns : atomic<uint64_t>
  symbol[32]   : char
  exchange[32] : char
```

- Bids are sorted descending by price (best bid first)
- Asks are sorted ascending by price (best ask first)
- Maximum 1000 levels per side
- Seqlock protocol: version odd = write in progress, even = stable
- `sequence_number` and `last_timestamp_ns` are the last update's, written inside its side's
  seqlock. A snapshot reads them first, under both sides' versions, so they are one update's pair
  and every update up to it is in both sides (#239)
