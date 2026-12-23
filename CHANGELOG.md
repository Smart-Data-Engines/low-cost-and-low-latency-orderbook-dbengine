# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). How a release is cut is in
[docs/releasing.md](docs/releasing.md); the record of every item - what was found, what was
measured, on which machine - is [docs/roadmap.md](docs/roadmap.md), whose item numbers are cited
here as `#N`.

## [Unreleased]

### Added

- **The client port's TLS handshakes are driven off the client loops** (#265), on
  `--tls-handshake-threads N` threads (default 1, `ob-tls-N`; 0 keeps them on the loops). A loop drove
  each new TLS session's handshake between the events of all its others, so two processes opening
  connections back to back raised the median `PING` of a session on the same loop 31-36 times with an
  RSA-2048 certificate. A loop is now given a session whose handshake is done: that `PING` takes
  10.4-10.6 us at the median beside them where it took 233-336 us, and 25-39 us at p99 where 483-532
  (m9g.xlarge and m8a.xlarge), and one thread takes about as many handshakes a second as a loop did.
  A handshake that fails, or is not done within `--tls-handshake-timeout-ms` (default 10 000), is closed
  on its thread and its place in `--max-sessions` given back: a client that connects and never begins
  its handshake no longer holds one for as long as it stays.
  `ob_tls_handshakes_total`, `ob_tls_handshake_failures_total`, `ob_tls_handshake_timeouts_total`,
  `ob_tls_handshakes_in_flight` and `ob_tls_handshake_seconds`.

- **A large `SELECT` is answered off its client loop** (#260), on `--large-read-threads N` threads
  (default 2, `ob-read-N`). A client loop ran a read to its last byte before it served another
  session, so every session on it - its `PING`, its writes - waited for as long as the read took: a
  `SELECT` of a million rows held a loop for 12-25 ms, and 55-59 ms in an LZ4 session (m9g.xlarge).
  The engine hands a read back once it is parsed and before a row is read when the index puts its scan
  at 100 000 rows or more - a row query with no price, side or level condition by its `LIMIT`, others
  and time buckets by the rows in their range - and its loop goes on serving its other sessions. The
  session waits for its answer, its later commands and its socket with it, so its answers come in the
  order it asked; a session in rings is answered on its loop. A read below the threshold pays a
  comparison with its `LIMIT`, or a walk of the index under its shared lock. The longest `PING` on the
  same loop while a million rows were read and sent: 0.13-0.41 ms on the m9g.xlarge and 0.08-0.26 ms on
  the m8a.xlarge, where 11.9-24.6 and 14.0-18.3 ms; a `MINSERT` beside it 0.46-0.64 and 0.19-2.05 ms at
  the longest - no longer than the same writer meets with no read beside it - where 12.5-20.5 and
  13.3-16.4 ms.
  `ob_off_loop_reads_total`, `ob_off_loop_reads_in_flight` and `ob_off_loop_read_wait_seconds`.

- **A FLUSH is answered off its client loop** (#261), on the threads of `--large-read-threads`. It
  wrote the rows waiting into segments on its loop, and every session of the loop waited for as long
  as that took: a `PING` beside a FLUSH of 500 000 rows in 1 000 books waited 141-149 ms on the
  m9g.xlarge and 147-182 ms on the m8a.xlarge, and 24-31 us and 30-147 us now. Past its refusals - a
  read-only node, a replica, a bootstrap, which answer on the loop as they did - its session waits for
  its answer, and a read sent after it sees what it wrote. A FLUSH with nothing waiting pays for the
  hand to the thread and back, 19.5-19.6 us at p50 where it took 14.1-15.8 (m9g.xlarge), and 10.1-10.9
  where 7.0-8.9 (m8a.xlarge).
  `ob_off_loop_flushes_total`, `ob_off_loop_flushes_in_flight` and `ob_off_loop_flush_wait_seconds`.

- Segment format 4, written where `segment-format = 4` (`--segment-format 4`) asks (#250): format 3's
  file with one more encoding a column may be in, runs of equal values each written as its step from
  the run before. A book's timestamps and sequence numbers are such runs, and as a seal writes them a
  recording of an order book's changes keeps its seven columns in 3.690 bytes a row where format 3
  keeps 3.797, and a recording of its snapshots in 0.481 where 0.525. This build reads formats 2, 3
  and 4. Format 3 stays the default: v0.1.0 cannot read format 4, and a node going back to it would
  start without the rows of every format-4 segment - it says so for each and removes nothing.
- `--scan-threads N`: a query's segments read on N threads at once (#246, stage 2 of a scan on
  several cores). A query of 32 768 rows in range or more, spread over two segments or more, is
  divided: each segment is read, its rows chosen and formatted - or added to their time buckets - on
  one of the pool's threads, and the query's loop puts the parts together in the segments' order, so
  the answer is the same bytes, `LIMIT`s and refusals included. The threads, `ob-scan-N`, run under
  `SCHED_IDLE` and hand a part its rows 128 at a time, entering the kernel between steps about every
  microsecond of their work while that has let another thread run, every 16 us otherwise (#248): on
  a kernel that preempts lazily a client loop woken onto a pool thread's CPU runs only at that
  thread's next entry, and entering once a batch of 2 048 rows had cost a writer on the same node
  8-20% of its rate. A row part's text is kept in chunks never copied or zeroed as it grows, which
  had been most of a large row answer's time on the pool. Measured on the x86 test host, four threads
  answered 1.9 M rows of one column in 8.3-12.4 ms where the same build took 25.2-26.1 without them,
  and their 81 one-minute buckets in 3.8-4.1 ms where 6.0, with a writer beside them within the levels
  a second it wrote without the pool; on the ARM test host the same queries took 27-38% of the time.
  **On under `boost`, the default** (#249), with a thread per usable CPU where there are two or
  more: a scan divides only while fewer client loops are serving, or have served in the last 2 ms,
  than the CPUs, so four connections asking at once answer as many queries as with no pool, where
  they answered 4-11% fewer. `eco` and `--scan-threads 0` leave it off. One query divides at a time.
  Metrics `ob_scan_parts_pooled_total`, `ob_scan_parts_inline_total`, `ob_scan_undivided_total` and
  `ob_scan_threads`; `docs/cli.md`, "A query on several cores".
- A restore to a moment after the backup (#34, point-in-time recovery). With `--wal-archive-dir
  <DIR>` a node puts every WAL file it closes into `<DIR>/<WAL identity>/`, with its size and CRC32C
  beside it: linked on the WAL's filesystem, copied, synced and read back on another. Retention
  removes no WAL file the archive does not hold, and a file already there with other contents is
  never overwritten - it stops archiving with an `ERROR`. `--wal-archive-interval-s` (default 60) rotates a WAL file that
  has held a record that long, so a quiet node's records reach the archive too. `ob_restore
  --wal-archive <DIR> --until <ns|time|end>` restores a backup and replays the archived records from
  its cut through the write path, up to the last checkpoint at or before the moment; it checks the
  archive before it creates anything, and refuses another lineage, a hole, a file that is not what
  its sum says, a moment before the backup and a mesh node's backup. Metrics
  `ob_wal_archived_files_total`, `ob_wal_archived_bytes_total`, `ob_wal_archive_failures_total`,
  `ob_wal_archive_pending_files` and `ob_wal_archive_oldest_pending_seconds`; alerts
  `OrderbookWalArchiveFailing` and `OrderbookWalArchiveBehind`; a dashboard row. `docs/operations.md`,
  "Restoring to a moment".
- `ob_flush()` in the C API (#244): every write so far becomes readable, and the engine stays open
  with its live books. The Python client's local `flush()` calls it when the library has it.
- `MREPLACE`, a side replacement (#233): `MREPLACE <symbol> <exchange> <bid|ask> <n_levels>
  [event_time_ns]` and its level lines, as `MINSERT` sends them, and the side becomes exactly those
  levels. The node removes every price the side holds and the block does not name, under the lock
  its write takes, and logs them in the same `DELTA` record as levels of quantity 0 in front of the
  update's own - so a replica, a peer, a replay and history see an ordinary update, and no record
  format changes. `n_levels` may be 0, which empties the side. `capabilities` announces
  `replace_side`; the Python client's `replace_side()` and `BookUpdate(replace=True)`, the C++
  client's `OrderbookClient::replace_side()` and the C API's `ob_replace_side()` send one, and
  both clients refuse before sending to a server that does not announce it.
  `ob_replace_side_removed_levels_total` counts the removals. Under `--auth-acl-file` it is a
  write, and meets an identity's symbols like `MINSERT`.
- Book summaries (#233): beside a symbol's segments, files `book.<time>.v1` hold its book by price
  as of one instant, and a book read starts from the newest one at or before its instant. A seal
  writes one every 65 536 rows of a symbol - more for a deep book - and a row that arrives later
  with a time at or before a summary's removes that summary first. Snapshots, backups, migrations
  and merges carry them. `ob_book_summaries_written_total` and `ob_book_summary_bytes_total` count
  them.
- Best tracks (#243): beside each book summary, a file `best.<time>.v1` holds the best price of each
  side after every instant at which it changed. The span runs from the summary the composition
  started from to this one. A series of the book (`OPEN`, `HIGH`, `LOW`, `CLOSE`, `TWAP`, also in
  rolling windows) reads one entry a change where tracks cover its range. Elsewhere it reads the
  rows, from the summary a track ends at.
  - A track is written with its summary, from the same composition, and kept true with it: the
    late row that removes the summary removes the track.
  - Snapshots, backups, migrations and merges carry tracks.
  - A track that does not read back costs the series its own span, read from the rows.
  - `ob_best_track_bytes_total` counts their bytes. A build before this ignores the files.
  - On the x86 host, a series over the last ten minutes of 3 M rows took 0.08 ms, against
    11.21-21.98 ms before tracks. A summary takes 5-10% longer to write with its track.

- Permissions per identity, opt-in with `--auth-acl-file` (#31). Each identity of the secret file
  gets a role:
  - `read` runs the queries;
  - `write` runs the writes as well;
  - `admin` runs everything, and alone runs `FAILOVER`, `MIGRATE`, `ADOPT`, `BACKUP`, `SHARD_MAP`
    and `SHARD_INFO`.

  An identity may also be limited to symbols and exchanges, by name or prefix. A refusal is
  `ERR forbidden: ...` and keeps the session. Without the file every identity may run every
  command, as before. `STATUS` of an authenticated session has a `role:` line under `identity:`,
  `admin` without the file. The file must be a regular file that only its owner, the server's
  user or root, may write.
- Rings in shared memory for a client on the node's host (#52, step 2). A session through the Unix
  socket moves with `RINGS`: the answer brings the descriptors of a sealed memfd and two eventfds,
  and from there commands and answers go through two single-producer rings - the same bytes the
  socket carried - with a bell rung only for a side that sleeps. The C++ client moves with
  `ClientConfig::rings` and polls its answer 20 us before it sleeps; `--rings off` and
  `--ring-bytes` (1 MiB a direction) bound it; `ob_ring_sessions_total`, `ob_ring_bytes` and
  `ob_ring_bells_total` count it. Pinned, `boost`, a client that polls and sends back to back: a
  `PING` in 0.47 us on an EPYC 9R45 and 0.93 us on a Graviton, against 2.96 and 4.68 through TCP;
  a one-level `INSERT` in 1.33 and 2.03 us. A command that finds the node asleep, after a pause,
  pays for waking it: 1.99-6.10 us (EPYC) and 3.16-3.23 us (Graviton) a `PING` through rings.

- A Unix socket beside the port, for clients on the node's host (#52, step 1). `--unix-socket <path>`
  serves the same protocol, `AUTH` and `--max-sessions` without TCP, and `--unix-socket-mode` (0660)
  is the file's mode before it takes a connection. It is not encrypted: the file's mode and its
  directory decide who may connect. Each connection is logged with the pid, uid and gid at its other
  end and counted in `ob_unix_connections_total`. A stale socket at the path is replaced, and a live
  one or a path that is not a socket stops the start. The Python client (`unix_socket=`), the C++
  client (`ClientConfig::unix_socket`) and `ob_backup --unix-socket` connect through it, and the
  packaged unit creates `/run/orderbook` for it. With the default profile and a client that polls,
  it took 1.4-1.7 µs off a command on an EPYC 9R45 and 1.9-2.4 µs on a Graviton (`PING` 3.06 to
  1.68 µs and 4.87 to 3.01). A client that blocks keeps less of it on a host whose idle CPUs sleep
  deeply ("Clients on the node's own host" in `docs/operations.md`).
- A certificate is replaced without a restart (#238). `SIGHUP` - `systemctl reload`, through the
  unit's new `ExecReload` - reads the TLS certificate, key and CA again from the paths the node
  started with, for every surface at once. New connections get the new certificate and open ones
  finish on theirs. Files the start would refuse are refused, and then every surface keeps the
  certificate it had and the node goes on. `ob_tls_reloads_total`, `ob_tls_reload_failures_total`
  and `ob_tls_certificate_not_after_seconds` follow it. Two alerts come with them,
  `OrderbookCertificateExpiring` two weeks before the end and `OrderbookTlsReloadFailed`, and a
  dashboard row ("Replacing a certificate" in `docs/operations.md`).
- The decoded columns a node holds between queries (#220) are held in an arena of 2 MiB regions
  (#223): a column evicted gives its memory back to the next, and the regions of the larger columns
  are advised for transparent huge pages. A query's first read of a large segment measured 0.38 to
  0.92 of the time it took, its narrow window faulting 40 pages where it faulted 1 258 (x86), and no
  query slower. `ob_decoded_columns_arena_bytes`, `..._free_bytes`, `..._regions` and
  `..._fallbacks_total` say what it holds.
- Books on huge pages (#51). Each symbol's book is made in a 2 MiB region the kernel is asked to
  back with transparent huge pages, 43 books to a region. On an EPYC and a Graviton host a write to
  one of 4 000 books measured 16-22% faster and a write through the engine 1.5-4.7% faster, with no
  difference at 64 books or fewer. `--book-huge-pages off` makes books on the heap as before, and `ob_book_arena_regions`
  counts the regions. One first write to a new symbol in 43 pays for zeroing a 2 MiB page
  (`docs/operations.md`, "Huge pages for the books").
- Rolling windows: `GROUP BY TIME_BUCKET(1m) ROLLING 15m` answers every bucket with the aggregates
  of the fifteen minutes that end with it - the rows' and the series' of the book alike, each what a
  bucket as wide as the window would answer (#44, step 3). The first windows reach back before the
  range, the ceiling counts the buckets they reach back to, and the window slides in constant time a
  bucket. This completes #44.
- A documentation site, built from `docs/` by MkDocs with `--strict` in CI, and not yet published
  (#40). It brings a five-minute tutorial from the release packages to a query, and a wire protocol
  reference. Every exchange the two show is replayed against the server in the integration battery.
- IPv6, on every listener and every connection (#236). A listener with no bind flag takes both
  families; `--bind`, `--replication-bind`, `--mm-bind` and `--metrics-bind` take an IPv6 address;
  a replica, a mesh peer and both clients dial a name, an IPv4 or an IPv6 address, every address of
  a name in turn; an IPv6 host is written in brackets wherever a port follows it.
- `examples/binance-live/`: the order books of ten Binance pairs written into a node as they arrive,
  read back as minute bars and as the top of each book, and drawn by a Grafana dashboard of the
  market as the node holds it and of the node itself - every process native (#43).
  `scripts/check_dashboards.py` holds an example's dashboard to the engine's metrics and to the ones
  its exporter writes.

### Changed

- **Pooled VWAP scans check bounded groups of nonnegative prices together** (#296).
  For COUNT and VWAP in one-second buckets over 238,080 BTCUSDT rows, median paired
  node CPU per query fell 19.93% on a Graviton m9g.xlarge (17.30–21.00% across six
  pairs) and 25.01% on an AMD EPYC 9R45 m8a.xlarge (24.67–25.78%). Client p99 fell
  17.93% and 20.25% respectively at the paired median. The scan still rejects an
  intermediate overflow even if later terms cancel it.

- **SELECT reuses the leading digits of nearby prices in seven-column batches** (#295).
  In six alternating Release pairs reading 238,080 BTCUSDT rows, median paired server CPU
  per query fell by 7.96% on the m9g.xlarge and 10.08% on the m8a.xlarge. The writer samples
  adjacent prices once per batch. Short prices can pay for that check without any reuse.
  The response bytes are unchanged.

- **The query thread writes its own rows directly into the SELECT reply** (#294). Pool workers
  can still prepare later parts in parallel. On a full BTCUSDT read, median server CPU per query
  fell from 10.43 to 7.61 ms on the m9g.xlarge and from 8.07 to 6.87 ms on the m8a.xlarge
  compared with #293 across six alternating rounds per build on each host.

- **A large read answered off the loop writes its answer in its session's buffer** (#293). A read handed to the
  threads off the client loop (#260) took a buffer of its own there, new memory for every read - grown by doubling, each
  growth a copy, faulted in a page at a time - while the session's send buffer, which every read on the loop writes in
  (#253), was let go. The session's buffer now goes with the read. On the m9g.xlarge a whole read of BTCUSDT's top 20
  levels (12.5 MB) takes 10.4 ms of the node's CPU instead of 14.2 and answers in 40.1 ms at the median instead of 46.0
  (six rounds); the node's page faults a query fall from 6 798 to 1 897.
  On the m8a.xlarge, the median CPU cost per full SELECT fell from 11.02 to 8.07 ms. Median p50 fell from 30.08
  to 27.49 ms.

- **A BOOK no longer waits for the writers to find its book** (#292). The lookup of a live book took the engine's
  lock, which a writer holds for its whole batch; the map of books has a lock of its own now, which the lookup takes
  shared and every change of the map takes exclusively under the engine's. On the m9g.xlarge a BOOK beside a
  pipelined ingest answers at a p99 of 15.0 us instead of 69.2, and a p999 of 23.9 instead of 143.9 (medians of six
  rounds); alone, and for the writers, nothing changed.
  With two writers on the m8a.xlarge, median BOOK p99 fell from 108.7 to 12.7 us. Without writers it stayed at
  6.2 us.

- **A reply's rows copy a repeated time and sequence number rather than write their digits again** (#291). An
  update's levels carry its time and sequence number, and a book's rows its label, so a reply's rows repeat both; each
  row wrote a 19-digit time and the number's digits afresh. They are copied from the last row's text where they repeat
  it now, in the same bytes. On the m9g.xlarge a BOOK costs the node 486 ns of CPU instead of 577 and is answered 3.12
  million times a second over two connections instead of 2.74 million; a SELECT of every row of a symbol 14% less CPU
  (medians of six rounds).
  On the m8a.xlarge, median CPU per BOOK fell from 470 to 388 ns over two connections. A full SELECT used 15.6%
  less CPU.

- **A time bucket's rows are added a run at a time, keeping only what the query's aggregates read** (#290). A
  `GROUP BY TIME_BUCKET` query added each row to every part of its bucket's state - first and last, extremes, three
  128-bit sums - whatever it asked, one row at a time through the bucket. The rows of a bucket that follow one another
  are now added in one pass, compiled for the aggregates asked; the answers are the same. On the m9g.xlarge a second's
  buckets over 238 080 rows answer in 304 us instead of 778 for COUNT, 638 instead of 868 for COUNT and VWAP, and 898
  instead of 990 for eight aggregates (medians of six rounds).
  On the m8a.xlarge, p50 fell from 652 to 222 us for COUNT and from 745 to 500 us for COUNT with VWAP. With all
  eight aggregates p50 changed by less than 1%.

- **A latency histogram's observation is one add to its bucket** (#289). Every read observes
  `ob_query_latency_seconds`, and the histogram kept its buckets cumulative, so a fast query's observation was an
  atomic add to each of twelve buckets, its count and its sum, on cache lines every client loop writes. A bucket
  holds its own observations alone now and the exposition adds them up, so `/metrics` reads byte for byte as before.
  On the m9g.xlarge a BOOK query costs the node 541 ns of CPU instead of 575, and 2.88 million are answered a second
  over two connections instead of 2.75 million (medians of six rounds).
  On the m8a.xlarge with two connections, median node CPU per BOOK fell from 471 to 451 ns. Throughput rose
  from 3.64 to 3.80 million queries/s.

- **A query of a narrow time range reads only the runs of a held segment that its range can reach** (#288). A read
  of a segment whose decoded columns are held between queries (#220) worked out, for every row of the segment,
  whether its time was in the range asked. The held timestamps now keep the least and the greatest time of each run
  of 2048 rows, and a read passes over a run its range misses; the answer is the same, rows out of time order
  included. On the m9g.xlarge a query of one second of BTCUSDT's top 20 levels answers in 30.4 us at the median
  instead of 65.1 us, at 17.6 us of the node's CPU instead of 49.1 (six rounds). `ob_decoded_columns_chunks_passed_total`
  counts the runs passed over.
  On the m8a.xlarge, the same one-second range took 22.2 us at p50, down from 49.8 us, and used 14.8 us of node
  CPU, down from 39.4 us.

- **A seal's search for its columns' encodings weighs the candidates over each column's first 16 384 values**
  (#287). A seal reuses the encodings its store's last segment chose and searches again every sixteenth segment, and
  that search weighed every candidate over the whole of each column - a third of what encoding a seal's columns
  cost. It weighs them over the first 16 384 values now and writes the whole column in the one chosen; a merge still
  searches whole columns. On the m9g.xlarge under a pipelined ingest the flush thread takes 6-11% less CPU a level,
  the writers no longer wait for room in the queue in a node's first seconds, and the longest batch is 38-58% shorter
  (medians of six rounds). New segments of Binance's top 20 levels take 0.1-0.3% more bytes, binance-diff's as many
  a row to four decimals.
  On the m8a.xlarge, flush CPU per level fell from 29.9 to 26.7 ns for flat ingest and from 33.9 to 30.7 ns for
  deep ingest. The six-round batch p99 medians rose from 589 to 626 us for flat ingest and from 671 to 791 us
  for deep ingest. The deep increase varied across repeat runs. Both p99.9 medians fell.

- **A seal's book summary is composed from the rows the seal wrote** (#286). A summary falls due at nearly every
  seal of a busy symbol, and it was composed by reading back and decoding the segment the seal had written a moment
  before. It is composed from the rows of the seal's blocks now, when they are all the rows after the symbol's last
  summary; the summaries and their best tracks are byte for byte the same. Under a pipelined ingest the flush thread
  takes 11-20% less CPU a level on both test hosts (medians of six rounds), and the m9g.xlarge's p999 batch latency
  is about halved. `ob_book_summaries_from_sealed_rows_total` counts the summaries composed so.

- **A drain's block and a store's columns grow without being zeroed first** (#284). #281 grew them by `resize()`,
  which zeroes what it adds before the rows are written into it, and glibc's memset took 1.0-1.5% of the node's
  samples on the flush thread under a pipelined ingest. Each row is now constructed where it stays: the flush
  thread takes 3-6% less CPU a level on both test hosts (medians of six rounds).

- **Every thread the node starts has a name of its own** (#283). The flush thread, the seal's sync, the WAL's
  removal, replication, the mesh, failover, the coordinator, metrics, snapshots, backups and the client pool's
  health check started their threads unnamed, and each carried the name of the thread that started it -
  `ob_tcp_server` for the flush thread and its neighbours - so `top -H` and a profile could not tell them apart.
  They are `ob-flush`, `ob-seal-sync`, `ob-wal-removal`, `ob-repl-primary` and so on now, listed in
  `docs/operations.md`.

- **A row's way from the pending queue into a store's columns costs less** (#281). A seal wrote a block's rows
  into the store's seven columns a `push_back` at a time, and a drain pushed each row into its pair's block and
  updated the block's range and flags through a pointer, each paying for its bookkeeping in memory for every row;
  a block that outgrew its reservation copied every row it held. The seal now writes a tile of rows at a time, a
  drain takes a run of one pair's rows in one step, and a block is reserved by the size of the take. Under a
  pipelined ingest the flush thread takes 2-3% less CPU a level on both test hosts (medians of six rounds).

- **A snapshot lists the segments of its cut alone** (#282). A snapshot - what a replica bootstraps from, a mesh
  peer joins with, and a backup is - took its WAL position and sealed every row up to it, then listed its files
  without holding the flush's lock, so a FLUSH or a flush tick in between could seal rows written after that
  position into a segment the snapshot then listed. A replica bootstrapped so held those rows twice: from the
  snapshot and again from the stream sent from its position. The snapshot now lists only the segments the index
  held at its cut.

- **A book summary stays true when a seal puts an instant's rows in another order** (#278). A tie on a timestamp
  goes to the row a scan delivers last, and a seal of a block with a late row (a client's event time, #105) can
  give a segment that starts before one indexed already: at an instant the two share, the rows change places. A
  book summary and its best track composed before the seal kept the old order, so a read from them answered
  differently than a composition of the rows, and the next summary composed from them wrote another track. Such a
  seal now removes the summaries and tracks from its segment's first row, as a late row's publication does. The
  embedded engine's flush (C API) indexed rows no block had published and removed no summary at all; it removes
  those at or after a new segment's first row now. Item #279 below resolves the tie itself.

- **The WAL files retention lets go are removed off the flush thread** (#277). The flush tick unlinked them
  itself, and a 512 MB file took it 34-37 ms on ext4 and 16-17 ms on XFS, twice in a round of a pipelined
  ingest, while the writers filled half the pending queue in 32-36 ms: most of the writes that still waited at
  the queue's ceiling waited during one. A thread of their own removes them now; `close()` returns once the
  removals asked for are done. Under the same ingest the flush thread takes 4-6% less CPU a level, and of the
  writes that waited at the ceiling after a round's first 400 ms, six rounds had 0 where they had 4
  (m9g.xlarge) and 1 where 11 (m8a.xlarge). The m8a.xlarge's batch p99 is 10-20% higher, the direction #276
  found there; see the roadmap.

- **A flush is asked for when half the pending queue's ceiling is queued** (#276). Writers asked for a tick only
  when the queue's million rows were full, so a node written faster than its interval drains - 12-16 M levels a
  second against the default 100 ms - stopped its writers at nearly every tick: 42-50 waits in a round of about
  3 s, each for a tick to take the queue, sync its WAL and drain it. The row that brings the queue to half its
  ceiling now asks for the tick, which runs while the writers fill the other half: under a pipelined ingest the
  batches' p999 is 0.56-1.5 ms where it was 8.2-8.9 ms (m9g.xlarge) and 2.2-2.5 ms where 9.4-10.3 ms
  (m8a.xlarge), with 2-8% more levels a second (medians of six rounds). On the m8a.xlarge, whose WAL is on
  ext4, the p99 doubled (0.55-0.77 ms where 0.26-0.39 ms): its WAL appends are slow more often while the WAL is
  synced, which the writers now write through rather than wait out at the ceiling; see the roadmap.

- **A drain looks a pair's store up once** (#275). The thread that drains the pending queue built and hashed
  `symbol.exchange` for every run of one pair's rows; it now remembers each pair's slot for the drain. The
  lookup's 0.5-1.4% of a node's samples under a pipelined ingest is gone, about half of it spent again on the
  map that remembers.

- **A book composed from a summary reads only the rows after the summary's time** (#272). A composition
  started at the summary's time, which took the segment the summary was made at: the summary a seal writes
  read the previous segment in full - and decoded it again - for the rows of its last instant, which the
  summary holds. Composing a summary costs 28.6-28.9 ns a row where it cost 31.6-31.9 (m9g.xlarge) and
  22.7-22.8 where 25.3 (m8a.xlarge), and under a pipelined ingest a round decodes half as many columns.

- **A book summary writes each row it composes where the row stays** (#271). Composing the summary a seal
  writes built each row on the stack and copied it twice, once into the book's label and once into its side,
  with loads a processor cannot forward from its store buffer: seven a level on the thread that drains and
  seals, counted on the m8a.xlarge, and two now. The composition's share of the node's samples under a
  pipelined ingest fell from 5.3-6.5% to 4.3-5.6% on both hosts, and with sides 500 levels deep that thread
  takes 45.6-46.9 ns of
  CPU a level where it took 48.3-51.1 (m8a.xlarge); elsewhere the difference is within the rounds' spread.

- **A write queues its rows for the flush without building two strings a level** (#270). Every level of
  every write is queued on its client loop for the columnar flush. The queue's entry carried the symbol and
  the exchange as two strings, built again for every level, in an entry put together on the stack and
  copied in - where a wide load of what narrow stores had just written stalled. An entry now carries a
  pointer to a name made once per pair, and is written in its place: 64 bytes where it was 120, so at its
  ceiling of a million rows the queue holds 64 MB of entries where it held 120. Under a pipelined ingest
  the client loops take 148.3-149.7 ns of CPU a level where they took 166.7-167.5 (m9g.xlarge) and
  107.8-109.7 where 121.9-124.2 (m8a.xlarge). A node then takes 11.27-11.41 million levels a second where it
  took 10.30-10.43, and 13.44-13.88 where 12.46-12.64, with a batch's median at 153.9-155.2 us where it was
  171.2-172.1 and 112.9-114.6 where 126.7-128.6.

- **A write finds its level in a book side by halves** (#268). Every level of every write looked for its
  price from the front of its side, and a new price looked again for where it goes: on a side of
  Binance's diff stream, 269 levels at the median and a thousand at the 90th percentile, most of what
  applying a level cost. One search by halves finds the same slots. A level of that stream takes 26.6-27.2
  ns where it took 140.2-141.1 (m9g.xlarge) and 23.6-23.7 where 108.6-109.4 (m8a.xlarge, the release
  packages' target). A pipelined writer on books 500 levels deep pushes 9.8-10.1 million levels a second
  where it pushed 6.3, with a batch's median at 177-179 us where it was 298-300 (m9g.xlarge). The books are
  the ones the search from the front kept, held by a test against a copy of it.

- **A seal encodes its columns into the same bytes for 26-41% less** (#267). After #266, encoding
  a segment's columns was the largest item of the flush thread - the one every writer's rows go through -
  in the node's profile under a pipelined ingest. The transforms divide as they find their divisor, in
  one pass where they took three or four. Simple8b starts at the first selector the word's first value
  fits, and judges a selector's window eight widths at a time. Runs are found without a branch a value,
  and blocks are packed through a 64-bit accumulator. A seal's encoding of the Binance recordings takes
  20.5-20.8 ns a row where it took 33.7-34.5 and 11.8-12.6 where 16.6-17.6 (m8a.xlarge), and 23.5-23.8
  where 37.8-38.0 and 14.3-14.7 where 23.6-24.4 (m9g.xlarge). Under the ingest, encoding's share of the
  node's samples fell from 8.4-8.7% to 6.2-6.4% and from 9.0-9.1% to 5.5-5.7%. Every block and every choice
  is the one the encoder before it made, held by a test against a copy of that encoder.

- **A book summary at a seal costs half of what it did** (#266). After a seal of a busy symbol the
  flush thread - the one every writer's rows go through - composes the book as of the segment's end
  (#233), and in the node's profile under a pipelined ingest that was a quarter to a third of the
  thread's time. A composition keeps its prices in a table rather than a `std::map`, and reads a span
  whose segments come in time order one after another as it decodes them, rather than through runs and a
  merge. Composing a summary of 65 536 rows takes 29.7-29.9 ns a row where 63.6-72.9 (m8a.xlarge) and
  33.0-33.3 where 74.2-77.9 (m9g.xlarge); under the ingest the summary's share of the node's samples fell
  from 9.1-9.3% to 5.1-5.5% and from 10.7-10.9% to 5.3-5.5%. The files are the bytes they were, and every
  book read by price composes through the same code.

- **Breaking: a listener with no secret listens on 127.0.0.1 unless told where** (#256). The client
  port without `--auth-secret-file` and `--bind`, and the replication and multi-master ports without
  `--cluster-secret-file` and their own bind flags, listened on every interface - which is what the
  package's configuration, with no secret in it, installed: a node anyone who reached it could read
  and write, and whose replication port streamed the whole WAL. They listen on `127.0.0.1` now, as
  PostgreSQL, MongoDB, ClickHouse and Redis do until told otherwise. `*` in a bind flag is every
  interface of both families - the way back - and a node announced through a coordinator at another
  host, with a port it needs on loopback by this rule, does not start. `--print-config` and the
  startup log say where each listener listens and why. `docs/upgrading.md` has what to change.

- **One flush sends a megabyte at most** (#260), on the socket and through TLS, and the loop serves its
  other sessions before the next: a client reading a large answer as fast as the loop sent it never
  filled its socket, and the loop sent the whole answer in one pass - every other session on the loop
  waited 4.7-10.3 ms while 45 MB went out (m9g.xlarge). The answer's bytes are the same, and a
  million rows take as long to read.

- **A session's large answers are written where its last one was** (#253): a row answer is written in
  the session's send buffer's room, lent to it when nothing is pending and taken back with the answer,
  and grows to what a batch needs within that room, where it grew by doubling, copying what it held
  and zeroing up to twice what its rows used. A full-range `SELECT` of 100 000 rows takes the server
  11-15% less CPU on the x86 test host and 17-24% less on the ARM one.

- **A large answer going out slowly no longer stalls its reactor** (#252). A partial send erased what
  went from the front of the session's send buffer, moving every byte still pending - up to tens of
  megabytes at each wakeup of a slow reader's large answer - while every other session on the
  reactor waited. The buffer keeps an offset of its first unsent byte now. With one client loop and a
  45 MB answer read 64 KiB every 5 ms, a `PING` beside it waited 61-83 us at p99.9 where it waited
  316-783 on the x86 test host, and 194-220 where 1 280-1 326 on the ARM one. An answer of 64 KiB or
  more with nothing queued before it becomes the send buffer rather than a copy in it.

- **A reply's numbers are written eight digits at a time** (#251): a number below 10 000 as one pair
  or two from a table, a longer one as words of eight digits, split by multiplications that work on
  every lane of a 64-bit word at once. Writing a row answer's text had been seven tenths of the
  server's time answering a full-range `SELECT`; on the x86 test host one of 100 000 rows takes the
  engine 1.87 ms where it took 2.42-2.43, and on the ARM one 1.92-1.95 where 4.27-4.29. A
  subscription's push of a row is written the same way and takes half the time or less. The bytes
  are the same.

- **A book summary is written with no sync of its own** (#247). Since #233 a busy symbol's summary
  fell due at nearly every seal, and each was synced, the file and then its directory: on a device
  capped at 7 MB/s that was a journal force a tick more, and a writer to a few symbols took 2.7%
  fewer levels a second. A summary is checked where it is read and a read that cannot use one
  composes the book from the rows, as with the best track beside it, so it is written unsynced; a
  start checks a summary's whole file rather than its header, since a power cut can now cut its
  prices short.
- **A scan hands its rows over a batch at a time** (#246, stage 1 of a scan on several cores): a
  candidate's columns and the rows chosen from them, rather than a row and two calls through
  `std::function` each. The server formats a row answer from the columns into its reply, and
  `GROUP BY TIME_BUCKET` sums them. Answers are the same bytes. On the x86 test host, 190 360 rows
  of three columns answer in 5.0 ms where they took 7.3, 80 one-minute buckets of 1.9 M rows in
  6.5 ms where they took 12.5, and 4 000 rows in 0.12 ms where they took 0.19. A format-2 column
  cut short, which reads as zeros past its end as before, now says so with a `WARN`.
- **A book at an instant is read by price** (#233, decision B'). `WHERE AT`, a `SNAPSHOT` and the
  series of the book (`OPEN`, `HIGH`, `LOW`, `CLOSE` and `TWAP` of the bid, the ask, the mid and the
  spread) apply every row up to their instant in time order, each setting its price's quantity and
  a quantity of 0 removing the price - which is how the live book applies an update. A row's
  `level` in the answer is its position in that book. They used to read the latest row of each
  level, which is the live book only for a writer whose every update is the whole side from its
  best level: a writer of the top N levels without removals, or of diffs, got a best price from
  history that the live book did not hold. **History written by a writer of top levels without
  removals reads differently now**: the prices that dropped out of its updates stay in the book,
  as they did in the live one. Such a writer sends removals, or uses `MREPLACE`.
- **A start rebuilds every live book** from the store, by price (#235): `BOOK` after a start is
  `WHERE AT` the last instant, after a clean stop, a crash, a snapshot bootstrap or a store adopted.
  A start used to replay the WAL's tail into the live book and nothing else, so after a clean stop
  `BOOK` refused every symbol and after a crash held only what came after the last checkpoint.
  The embedded engine of the C API rebuilds its live books when it opens, too: a side replacement
  after a reopen - which the Python client's local `flush()` is - removed nothing, because it found
  the side empty.
- A level count `MINSERT` cannot read - 0, past 1000, a word - and level lines that never came are
  refused by name, where they were answered `unknown command` (#222).
- A pass of the client loop that nothing woke no longer reads the subscription hub's eventfd or
  takes its lock (#52): the polling loops of `boost` were paying both on every pass, and a round trip
  through TCP or the Unix socket is 0.08-0.15 us shorter for it on an EPYC 9R45 and 0.17-0.34 us on
  a Graviton.
- A seal no longer writes a column as runs a value or two long to save a few percent (#223): a runs
  candidate is weighed as larger by half its runs per value, and taken only where it is that much
  smaller. binance-diff's columns, as sealed, decode in 5.55-5.57 ns a row where they took 7.09-7.15
  on the EPYC host, and in 5.61-5.64 where 7.04-7.13 on ARM, for 1.1% more bytes; binance-top20's,
  whose runs are long, as before. A merge chooses as it did.
- A column of short runs decodes faster (#223): where its runs average two to eight values, a run of
  up to eight is written whole, with nothing branching on its length, and a 16-bit column's in one
  vector. On a recording of an order book's changes, its levels, sequence numbers and timestamps
  decoded 21-40% faster on an EPYC and a Graviton host, its seven columns a fifth faster, and the first
  query after a load took 0.89-0.92 of the time.
- A column of runs decodes faster again (#223), the format unchanged: a run longer than eight values is
  written eight at a time where it was written value by value, a 64-bit column's eight are added up
  rather than multiplied, and whether the runs cover the values is checked without an unsigned 64-bit
  maximum, which neither AVX2 nor NEON has. A recording of an order book's changes, its seven columns
  as sealed, decodes in 4.79-4.84 ns a row where it took 5.49-5.52 on an EPYC 9R45, in 5.10-5.18 where
  5.82-5.84 built for x86-64 as the packages are, and in 4.85-4.86 where 5.60-5.64 on a Graviton; a
  recording of its snapshots in 2.18-2.29 where 2.34-2.93, and 2.15-2.17 where 3.18-3.24. On a node,
  the time-bucket query over that recording and over a synthetic set of a million rows took
  0.40-0.75 of the time on its first run after a load and 0.35-0.68 after it.
- A seal weighs a candidate of short runs twice as heavily as it did (#223): runs decode a step a
  run, and charged 100% of their runs per value where they were charged 50, they are chosen only
  where they save that much more. A recording of an order book's changes decodes 8-12% faster in
  segment format 3, as sealed, for 2.5% more bytes on disk (3.82 → 3.92 a row); a recording of its
  snapshots and the comparative dataset are as they were. The README's storage figures are measured
  again with it.
- A column packed in blocks decodes 18-52% faster (#49): a block of 1 to 56 bits a value is unpacked
  by a function of its width, eight values at a time with each one's byte and shift constant, where
  one loop worked out every value's at run time. On a recording of an order book's changes, whose
  seal puts its quantities in blocks in half of its segments and its side in four of ten, those
  columns took 0.87-0.95 of the time, and its seven columns as sealed from as long as before to 5%
  less.
- A column of runs averaging more than eight values decodes faster where their lengths follow no
  pattern (#223): its short runs are written eight at a time too, where they were written value by
  value at a branch each run's length decided, mispredicted about every other run on a recording of
  an order book's changes. Where the lengths repeat, as a book's snapshots' do, nothing changes. In
  segment format 4 that recording's seven columns, as sealed, decode in 4.11-4.19 ns a row where they
  took 4.36-4.52 on an EPYC 9R45, 4.36-4.39 where 4.69-4.74 built for x86-64 as the packages are, and
  4.36-4.40 where 4.59-4.66 on a Graviton; in format 3, and the snapshots' in either format, within
  2.3% of before.
- `SIGHUP` does not stop the server (#238). Nothing handled it, so its default action ended the
  process. A node without TLS now logs that there is nothing to reload and goes on, and `SIGTERM` is
  the signal that stops a node.
- A narrow column of three, five, six or seven bytes a value decodes up to six times faster: each
  value is put together in a register, where a `memcpy` into a zeroed 64-bit value went through a
  stack slot no load could be forwarded from (#223). Decoding binance-top20's seven columns went from
  6.95 to 2.42 ns a row on the EPYC host and from 6.83 to 3.10 on ARM.
- A port with no bind flag listens on IPv6 as well: `::`, both families on one socket, where it was
  `0.0.0.0` (#236). On a host whose firewall covers IPv4 alone, such a port is now reachable over
  IPv6. `--bind 0.0.0.0`, and the same in `--replication-bind`, `--mm-bind` and `--metrics-bind`,
  keeps a port on IPv4 as it was ("Listeners after v0.1.0" in `docs/upgrading.md`).
- A replica's connection to its primary gives up an address after 5 s, where a blocking `connect()`
  waited out the kernel's SYN retries - minutes - before the replica's own retry could begin (#236).
- `ob_flush()` and `ob_engine_destroy()` take the embedded engine's segments and WAL to the device,
  with one `syncfs()`, before the checkpoint that claims them (#245, the server's rule from #160).
  Nothing had synced an embedded segment.
  - A flush after a write waits for the device: 2.79-3.03 ms median after one update of 100 levels,
    where it took 0.11-0.19 ms (i3-7100U, ext4 over LUKS on NVMe). A flush with nothing new does
    not wait.
  - `ob_flush()` answers `OB_C_ERR_IO` when the sync fails. The rows are written and readable, and
    from then on no checkpoint claims anything until the engine is created again.
- Between releases the version is the next one as a development version: `0.1.1.dev0` now, in
  `ob_tcp_server --version`, `STATUS` and the wheel, and `0.1.1~dev0` in the packages, which pip,
  dpkg and rpm all order after 0.1.0 and before 0.1.1. Everything built from `master` after v0.1.0
  had called itself 0.1.0 (#234).

### Fixed

- **An exchange name containing a dot is now refused** (#169). A symbol such as
  `BRK.B` still works. Previously, `BRK.B` on `EX` and `BRK` on `B.EX` shared
  a book, sequence numbers and stored rows. The C++ router now keeps dots in
  the quoted symbol. Check [older data](docs/upgrading.md#exchange-names-before-an-upgrade)
  before upgrading. An already mixed segment can retain just one instrument name.
  On EPYC 9R45 m8a.xlarge, 12 pairs of 144-million-level flat-book runs
  at saturation used 1.12% less node CPU per level through FLUSH (−1.95%
  to +0.85% change). Batch p99.9 rose 8.04% (−7.10% to +21.30%).
  The roadmap records the WAL stalls and the fixed-rate control.

- **A late write can no longer reverse a tie when its block becomes a segment** (#279).
  Newly sealed segments record local write order. The book at an instant, FIRST and LAST
  keep the same winner across sealing, reopening and compaction. Range reads with LIMIT
  can select different rows when file order and write order disagree. Older files keep
  their previous relative order. See [the upgrade note](docs/upgrading.md#write-order-in-old-segments).
  In a one-instant FIRST/LAST query with 64 segment starts in reverse order, the
  corrected result cost 1.09% more node CPU on Graviton m9g.xlarge (0.55–2.16%)
  and 2.17% more on EPYC 9R45 m8a.xlarge (1.53–3.31%) in six alternating pairs.

- **A write paid for every subscriber of its book, on its own thread, and more for each one** (#263).
  Its notification reached each subscription once a row, and the server took the hub's lock, searched
  every queue of the hub for the subscription's, and formatted the row anew for each - on the writer's
  client loop. With 1 000 sessions subscribed to one book a `MINSERT` of 20 levels cost its writer
  4.6-4.7 ms on the m9g.xlarge and 3.7-3.8 ms on the m8a.xlarge with four client loops, a push 229-234
  and 183-190 ns. Now a write reaches each subscription once, its queue by id, and a row is formatted
  once a write and shared: 0.91-0.94 and 0.62-0.69 ms, 45-46 and 31-34 ns a push, and the subscribers
  are sent four to six times the writes in the same time. With no subscriber a write costs what it
  did; the pushes are the bytes they were.
- **The documentation showed a `SUBSCRIBE` no version accepts** (#263): `SUBSCRIBE 'SYM'.'EXCH'`, in the
  README, the query language's wire example and the roadmap. The form is `SUBSCRIBE * FROM
  'SYM'.'EXCH'` - or a select list, which a push ignores.

- **An answer past what a session may be sent is refused where it passes it, not after its last row**
  (#257). Since #152 such an answer was refused and the session kept - but built in full first: on
  the m9g.xlarge a `SELECT *` of eight million rows formatted 367 MB, took the node's resident memory
  up by 912 MB and held its client loop for 225 ms, to be told no. A row answer is measured against
  the session's 64 MiB as it is built now, and the scan stops at the batch or the part that passes
  it; a divided scan hands its pool no more parts than the answer has room for, and a part of a text
  answer stops at the ceiling. On a session with `COMPRESS LZ4` the frame is what is measured, built
  as the rows come, so text past the ceiling in a frame under it is still an answer. The refusal says
  how many rows were within it: `ERR answer is larger than the 67108864 bytes a session may have
  queued, past its first N rows; narrow the query or add LIMIT`, where it said the answer's size.

- **The C++ client's `compress` option is refused by name** (#259). Its LZ4 path could not compress a
  session in any build: the client waited for an answer to `COMPRESS LZ4` that the server never sends,
  so the connection failed as `server does not support LZ4 compression`, and nothing it sent or read
  was framed. `ClientConfig::compress` and `PoolConfig::compress` set to `true` are refused by
  `connect()` before a socket is opened, naming the Python client's `compress=True` as the way to an
  LZ4 session; the `OB_CLIENT_LZ4` CMake option, which built the dead path, is gone.

- **A read on a node being demoted or promoted no longer reaches a replication client being built or
  destroyed** (#254). Every `SELECT`, `FLUSH`, write and backup asks whether the node is installing a
  snapshot, on its client loop, and it asked the replication client through a pointer the failover
  thread replaces: ThreadSanitizer reported the read of a client being built, and the same read of a
  client being destroyed is a use after free. The answer is a flag of the engine's, which the client
  keeps.

- The embedded engine of the C API, which the Python client's local mode loads, replays its WAL
  when it opens (#245). A process that ended without `ob_flush()` or `ob_engine_destroy()` lost
  every write since the last of them, because an open read no record of the WAL.
  - A flush and a close now append a checkpoint, and an open applies the records after the last one
    again, into the live books and the segments, and flushes them.
  - A record a segment already holds is skipped by the WAL position the segment records. A segment
    of an older build records none, and is judged by the time of its last row.
  - WAL files wholly before the last checkpoint are removed; nothing removed them before.
  - The first open of a directory an older build wrote reads its whole WAL, once: such a WAL holds
    no checkpoint.
  - An open after a process ended at a million unflushed rows of one symbol took 662-708 ms, and
    found every update, where before it found none (i3-7100U, Release, ext4 over LUKS on NVMe).
- A local flush no longer reopens the embedded engine (#244). Since #235 an open composes every book
  from history, so a flush with nothing new took 94-146 ms at a million rows of one symbol, where it
  took 0.3-1.1 ms before; with `ob_flush()` it takes 0.02 ms or less (i3-7100U, Release).
- The C++ client read an answer with a header and no rows - a query that matched nothing, `BOOK` of
  an empty book - as an error, `missing header`; it is an empty answer now.
- A device slower than the writes no longer refuses them before admission knows its rate (#190,
  step 9).
  - **Before:** the writers filled the pending queue's million rows, about 34 MB of WAL, and the sync
    after them was their wait. On an m9g.xlarge with the volume's writes capped at 5 MB/s, writes
    were refused in 7 rounds of 8.
  - **Now:** under `--fsync-policy interval` a writer also waits while the WAL written since the
    last completed sync is at a budget, and asks for the flush at half of it. The syncs set the
    budget to about a second of the device's writing.
  - `ob_wal_sync_budget_bytes` is the budget, `ob_writer_wal_budget_waits_total` counts the waits,
    and `OrderbookWritersWaitingForTheWal` alerts when they go on for ten minutes.
  - While admission is in force, the rows a tick drained pay for the stores it seals by age, one
    store for each 8 192 rows.
  - **Measured:** no round refused at 5 MB/s, and the worst batch was 2-8 times shorter at every
    limit from 5 to 30 MB/s. With no limit nothing was lost.
  - **The cost:** at 7 and 10 MB/s it takes 1.7% and 0.8% of the levels a second. That is the
    filesystem journal of the more frequent syncs.
- Code scanning has no open alert in our own code (#241). All fifteen were fixed in code and none
  was dismissed. The engine owns its read-only flag where it held a raw pointer into the server's
  storage. The replication manager gets its engine at construction instead of through a setter that
  had to lock against its own loop. If a port will not bind, the server now stops its metrics endpoint
  before the engine closes. Before, the engine went first while the endpoint could still read the
  engine's registry. The rest are an unreachable static function, an always-true comparison with dead
  code behind it, a hidden declaration, nine unused locals and a `switch` whose longest cases are
  functions now.
- The tree builds with clang 21 (#240). It failed on a member nothing read,
  `AntiEntropyManager::registry_`, which is gone, and in googletest's own sources, which the
  warnings-as-errors meant for our code no longer reach. The test that looks for a member written and
  never read keyed members by name, so a live one in another class hid a dead one. It keys them by
  the header that declares them now, and found a second, `MultiMasterManager::hlc_`, gone too.
- A client resuming a subscription from a book, as documented, could lose updates (#239). The
  documentation said to take the book, then subscribe, and drop the pushes at or below the book's
  sequence number. That order loses what is written between the two: with a writer running, 48 of 50
  trials of a probe lost updates. And the book's number was read after its levels, so it could name
  an update a side did not hold yet, whose push the client then dropped as already in the book. The
  number and timestamp are now read before the levels, as one update's pair, so every update up to
  the number is in the book. The documented order is subscribe, then the book, and a subscription
  is in force for every write after `SUBSCRIBE` answers. The aggregates' `timestamp_ns` and
  `sequence_number` come from the same pair. In the Python client a pushed row's `side` is `"bid"`
  or `"ask"`, as in every other row; it was the wire's 0 or 1.
- The man page said nothing on the wire is encrypted, which stopped being true with #30. It names the
  three TLS surfaces now, and the signals the server takes (#238).
- The Python client finds and cuts an answer in bytes, and decodes it after. It cut by the length
  of the decoded text encoded again, so a byte that is not UTF-8 took two bytes of the next answer
  of a pipelined batch with it. Bytes that begin no answer are refused at once by name, where they
  were read until the timeout (#237).

### Known issues

- At saturation with the WAL and segments on the same ext4 filesystem, a slow
  WAL write can stall another writer. On an EPYC 9R45 (m8a.xlarge), moving the
  segment sync to the start of the next flush tick raised batch p99.9 by a
  median 19.82% across six pairs (+14.67% to +40.44%). Both schedules tested
  in #297 were rejected. The engine keeps its existing sync schedule.
- The embedded engine syncs its WAL at a flush and a close, not at each write: a power cut or a
  kernel crash loses what was written since the last of them. Nothing in the C API asks for a sync
  of each write, as the server's `--fsync-policy every` does.
- A series of the book reads every row of its range by price: 7-12 times what it cost before #233
  for a writer of whole sides (#243).

## [0.1.0] - 2026-10-12

The first release. What it contains, by area:

### Storage and durability

- A write-ahead log with CRC32C on every record and a configurable fsync policy (`--fsync-policy`),
  rotation, and recovery that replays what the last checkpoint does not cover.
- An in-memory book per symbol in struct-of-arrays buffers read under a seqlock.
- Columnar segments on disk: time-partitioned, sealed without the engine's lock and merged in the
  background into segments of up to 262 144 rows (#165). In segment format 3 (#219) a segment's seven
  columns are one file, each column checksummed and in whichever of its candidate encodings is
  smallest - less the column's minimum or the value before it, divided by what the values share, in
  Simple8b, runs, fixed-width blocks or the bytes each value needs, under LZ4 at a seal and ZSTD at
  a merge where that pays. Segments written in format 2 are read as they are, and
  `--segment-format 2` keeps writing them.
- TTL retention, and segments that survive a power cut (#160).
- On a device slower than the ingest, writes admitted at the rate it takes rather than refused when
  the pending queue stays full (`--write-admission`, #190), the seal's sync in the background, and
  seals that bring what waits in memory under its budget a few large stores at a time (#205).
- Backup into a server's `--backup-dir` (`BACKUP`, `ob_backup` for cron) and restore into an empty
  directory with `ob_restore`, which checks a backup whole before it writes anything (#34). No
  restore to a moment between two backups yet.

### Queries

- A SQL-like language: conditions on time and price with `=`, `<`, `<=`, `>`, `>=` and `BETWEEN`
  that narrow each other (#199), `LIMIT`, `SELECT` lists that read only the column files they need
  (#139), conditions on the side and the level (#200), snapshots of the book at a time (`AT`) that
  read only the segments able to change it (#47, step 1), and aggregates - VWAP, spread, mid-price,
  imbalance, depth - each function of one side naming it (`VWAP(bid)`, #200), carrying their scale
  and telling an empty aggregate from a zero.
- Aggregates over time buckets of the stored rows - `GROUP BY TIME_BUCKET(1m)` with `COUNT`, `FIRST`,
  `LAST`, `MIN`, `MAX`, `SUM`, `AVG` and `VWAP`, the conditions narrowing the rows they read, read by
  `query_buckets()` in the Python and C++ clients (#44, step 1) - and series of the book through
  them: `OPEN`, `HIGH`, `LOW`, `CLOSE` and the time-weighted `TWAP` of the best bid, the best ask, the
  mid and the spread, every bucket of the range answered (#44, step 2).
- `BOOK` for the live book over the wire, and `SUBSCRIBE` for rows pushed as they are written.
- Conditions that narrow the read as well as the answer (#47 step 2):
  - a segment records the range of its prices in `meta.json`;
  - a segment whose range or level set proves no row of it meets a query's price, side and level
    conditions is not opened;
  - a row that fails them is not built;
  - `LIMIT n` ends the read at its `n`th row.

  `SELECT`, time buckets and the series of the book read through it, and a filter's columns are
  checked a chunk at a time, in loops the compiler vectorizes (#225).
- Format 3's decoded columns held between queries, within `--decoded-cache-mb` (256 MiB by
  default; 0 holds none): a query reading a column held reads neither its file nor its checksum and
  decodes nothing. A segment read once is the first to make room, and a merge, retention, a drop or a
  snapshot install takes a segment's columns with it (#220).

### Replication and availability

- WAL streaming replication with snapshot bootstrap of replicas, lag in the bytes a replica has yet
  to acknowledge, and a new WAL lineage after a snapshot is installed (#197). A replica rejoining
  under writes takes its snapshot and reaches the stream - 0.30 - 0.39 s on two hosts - where before
  every attempt was abandoned and the next failover lost the whole round (#214). Replication is
  asynchronous: what an unplanned failover can lose is in `docs/operations.md`, "What a failover
  keeps".
- A catch-up under writes reads what is written while it runs from the WAL, and ends where the writes
  are (#231). It held those records in memory, against the 16 MB ceiling of a replica that does not
  drain, so under about 15 MB of WAL a second every catch-up longer than a second ended in a silent
  disconnect mid-record, and the replica came back further behind each time: measured on two hosts,
  it never finished. A catch-up that falls `4 x --wal-rotate-bytes` further behind the end of the WAL
  than it began is ended, so a replica slower than the writes cannot hold the primary's disk (counted
  by `ob_replica_catchups_abandoned_total`). Every disconnect is a log line on both sides, and a replica
  no longer logs two INFO lines for every record it applies.
- A replica whose position the primary has freed takes its snapshot under writes (#232). Live records
  reached it between `ERR WAL_TRUNCATED` and `SNAPSHOT_BEGIN`, and it abandoned every attempt and asked
  again five seconds later, for ever. A primary sends a refused replica nothing until it asks again,
  and a replica skips a live record before `SNAPSHOT_BEGIN`, for a primary from before the fix.
- A replica that is joining does not stand for election (#215). From giving up its store to follow a
  stream - a discard or a snapshot - until its primary says the catch-up ended (`CAUGHT_UP`,
  announced as `STREAM <id> caught_up`), it holds part of the stream, and electing it made the node
  returning after it discard the writes it had not received. The record is `repl_joining.txt` in the
  data directory, written before anything is replaced; a primary lost in that window leaves the
  cluster without one until a node that holds the stream returns, and removing the record lets the
  joining node stand anyway. `STATUS` says `joining:`, `ob_replica_joining` and
  `ob_failover_abstaining` say it to Prometheus, and the alert `OrderbookNoPrimaryWhileJoining`
  fires when an abstention lasts a minute.
- Automatic failover through etcd with epoch fencing, and graceful handover to a named replica;
  a primary that gives the role up replicates from whoever takes it (#201). A handover loses no
  acknowledged write and takes a monitor tick rather than a lease TTL: the outgoing primary closes
  writes and keeps streaming, and its target stands once it holds the stream (#204).
- Multi-master replication: per-origin numbering, version vectors sent in parts, catch-up, lag in
  records, conflict resolution by hybrid logical clocks and last-writer-wins. A peer is dialled at
  the address it last registered, and never at a node's own (#216). The procedure for a mesh across
  hosts in `docs/operations.md` has been carried out on two hosts and corrected where it failed, and
  a node says at its start when its advertised address is loopback and its coordinator is not (#217).
- Sharding by symbol on a consistent-hash ring, and moving a symbol between shards with its rows
  (#196).
- Rolling upgrades: the previous version's server and this one, side by side, in both directions
  (#56, `docs/upgrading.md`).

### Operations and security

- Challenge-response authentication of clients, replication links and mesh peers; TLS 1.3 on all
  three, mutual on the node links.
- Prometheus metrics, a Grafana dashboard and alert rules tested with `promtool`.
- A configuration file, a systemd unit and a man page; `.deb`, `.rpm` and `.tar.gz` packages: every
  entry root's and none writable beyond its owner (#210), and the user the unit runs as created by
  the `.deb` and the RPM (#211). They run wherever glibc is 2.34 or newer - built on Ubuntu 22.04
  with gcc-12 and libstdc++ linked in, and installed with `apt` on Ubuntu 22.04 and 26.04 and with
  `dnf` on Amazon Linux 2023 (#212). Their checks pass on Ubuntu 26.04 as well (#209).
- The address each listener binds: `--bind`, `--replication-bind`, `--mm-bind`, `--metrics-bind` (#203).
- Builds without a warning with GCC 13 to 15 and clang 18, on ARM64 and on x86-64 at any of its
  levels - including x86-64-v3, the default of GCC 15 on Ubuntu 26.04 - and with the AVX2 and
  AVX-512 paths of the aggregation engine, which CI builds and tests (#207). GCC 12, the oldest
  compiler it takes, builds it too - CI builds the packages with it - with two of its warnings about
  libstdc++'s own code left as warnings (#221); an older one, or a clang older than 15, is refused at
  configure time, saying what to use (#213).

### Clients

- The wire protocol names what it cannot read: a token a command has no place for (#107), and an
  argument it could not read or one missing - the field, the token and what the command takes
  (#222). `unknown command` is for a word that is not a command, and for an `AUTH` line of the
  wrong shape.
- A C++ client and a C API. Over TLS the client's calls report a server that has gone as an error;
  they no longer raise the SIGPIPE that ended the application around them (#208). The C++ client's
  `query_named()` reads any row answer by the names in its header (#230).
- A Python client over TCP, with a pool mode, a sharded mode and LZ4 session compression, and a
  local mode over the C API library the packages install. `query_rows()` reads any row answer by
  the names in its header, as tuples of ints, in under half the time `query()` takes (#229).
