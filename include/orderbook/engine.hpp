#pragma once

#include "orderbook/admission.hpp"
#include "orderbook/sync_budget.hpp"
#include "orderbook/aggregation.hpp"
#include "orderbook/chunked_queue.hpp"
#include "orderbook/columnar_store.hpp"
#include "orderbook/compaction.hpp"
#include "orderbook/data_model.hpp"
#include "orderbook/epoch.hpp"
#include "orderbook/failover.hpp"
#include "orderbook/hlc.hpp"
#include "orderbook/log_episode.hpp"
#include "orderbook/metrics.hpp"
#include "orderbook/multi_master.hpp"
#include "orderbook/query_engine.hpp"
#include "orderbook/snapshot.hpp"
#include "orderbook/replication.hpp"
#include "orderbook/row_names.hpp"
#include "orderbook/scan_pool.hpp"
#include "orderbook/book_arena.hpp"
#include "orderbook/soa_buffer.hpp"
#include "orderbook/sequence_tracker.hpp"
#include "orderbook/version_vector.hpp"
#include "orderbook/wal.hpp"

#include <optional>
#include <atomic>
#include <deque>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace ob {

class WalArchiver;

/// The data directory's note that its numbering from before per-origin numbers is closed (#187).
/// What keeps a later start from closing it again: a node that joined after the close numbers a symbol
/// from 1, and closing again would take its records below kClosedNumberingBase for ones this node
/// has. A file that is not a segment's (is_segment_file()), so no snapshot carries it: set from the snapshot's vector
/// when one is installed, and by `restore_backup()` from the backup's description (#34).
inline constexpr const char* kNumberingClosedFile = "numbering_closed";

/// TTL / data retention configuration.
struct TTLConfig {
    uint64_t ttl_hours{0};                  // 0 = disabled
    uint64_t scan_interval_seconds{300};    // default 5 minutes
};

/// The event time before which a segment has expired under a retention of `ttl_hours`: a segment
/// whose newest row is older than this goes. 0 - nothing has expired - when the retention is 0,
/// which is the flag's "keep everything", or when it reaches back past the epoch (#163).
///
/// `wall_now_ns` is **the wall clock**, `wall_clock_ns()`, because a segment's times are event
/// times - nanoseconds since the Unix epoch, whether the server stamped a row on arrival or the
/// client gave its time (#105) - and a cutoff is a comparison with them only on the same clock. The
/// sweep used to read `steady_clock`, which counts from boot. On a machine up for less than the
/// retention the subtraction wrapped, the cutoff came out past every timestamp and the first sweep
/// deleted every segment: measured, a restart with `--ttl-hours 24` on a machine up 21.5 hours
/// took 200 rows and both their segment directories to none. On a machine up for longer the cutoff
/// was a few hours into 1970, so nothing ever expired.
///
/// Saturating, and without a product that can overflow: `ttl_hours` comes from a flag that takes
/// any `uint64_t`, and a retention of a million years is a request with an answer, not a wrap.
constexpr uint64_t ttl_cutoff_ns(uint64_t wall_now_ns, uint64_t ttl_hours) {
    constexpr uint64_t kNsPerHour = 3600ULL * 1'000'000'000ULL;
    if (ttl_hours == 0 || ttl_hours > wall_now_ns / kNsPerHour) return 0;
    return wall_now_ns - ttl_hours * kNsPerHour;
}

/// One write for `Engine::apply_deltas()`: the update and its levels, both the caller's, which must
/// outlive the call. Pointers, not a copy of the update: the engine copies it once, into the batch
/// it numbers, and a second copy here was 88 bytes per write for a batch of one (measured with the
/// rest of that path's overhead: 390 instructions per single in-process write, #155).
struct ClientWrite {
    const DeltaUpdate* update{nullptr};
    const Level*       levels{nullptr};
    /// 0, or the adoption of the write's symbol (`Engine::begin_adoption()`) this shard took it on
    /// (#196): stored only while that adoption stands, which is checked under the lock the WAL
    /// append takes. The server's ownership check is made without it, and a write it let through
    /// that reached the log after the adoption was abandoned would leave a row on a shard that
    /// neither owns nor adopts its symbol - which nothing drops again.
    uint64_t           adoption{0};
    /// Whether the update is the whole side (`MREPLACE`, the incremental books' resynchronisation):
    /// every price the side holds and the update does not name is removed. The engine adds those
    /// removals to the update, as levels of quantity 0 in front of its own - a full side has no
    /// room for a new price until they are applied - before the update is numbered and logged, so
    /// the WAL record, the replicas, the peers and history all see an ordinary update, and no
    /// record format changes.
    bool               replace_side{false};
};

/// What happened to one write of a batch: the status `apply_delta()` returns for it, or - where
/// `apply_delta()` would have thrown - the message of what it threw, which is the text a client is
/// sent. `error` is empty exactly when nothing was thrown.
struct WriteOutcome {
    ob_status_t status{OB_OK};
    std::string error;
};

/// Top-level facade that owns and coordinates all subsystems.
///
/// Subsystem ownership order (construction/destruction):
///   wal_ → agg_ → buffers_ → stores_ → combined_store_ → query_engine_
///
/// Requirements: 7.3, 7.4, 7.5, 8.1, 8.3
class Engine : public RoleTransitionHandler {
public:
    explicit Engine(std::string_view base_dir,
                    uint64_t flush_interval_ns = 100'000'000ULL,
                    FsyncPolicy fsync_policy = FsyncPolicy::INTERVAL,
                    ReplicationConfig repl_config = {},
                    ReplicationClientConfig repl_client_config = {},
                    FailoverConfig failover_config = {},
                    TTLConfig ttl_config = {},
                    MultiMasterConfig mm_config = {},
                    size_t wal_rotate_bytes = 512ULL << 20,
                    std::string_view wal_dir = {});

    ~Engine();

    // Non-copyable, non-movable
    Engine(const Engine&)            = delete;
    Engine& operator=(const Engine&) = delete;
    Engine(Engine&&)                 = delete;
    Engine& operator=(Engine&&)      = delete;

    /// Open the engine: replay WAL + rebuild columnar index + start flush thread.
    void open();

    /// Close the engine: flush all dirty data + stop background thread.
    void close();

    /// Incremental two-phase flush: drain pending rows (Phase A, under mutex)
    /// then write segments to disk and merge index (Phase B, no mutex).
    void flush_incremental();

    /// One flush tick on the calling thread: what the flush loop runs every interval - drain, seal
    /// the stores that are due and only those, refresh what the mesh is told. A test seam: a test
    /// that needs a tick's decisions rather than `flush_incremental()`'s seal-everything runs one
    /// with the loop's interval out of the way, and knows when it has finished. Serialised with the
    /// loop and with `flush_incremental()` by `flush_mtx_`, which the tick takes.
    void flush_tick_for_test() {
        flush_tick();
        // And the checkpoint its seal's sync was for (#190): a tick leaves that sync in the
        // background, and a test of what a tick leaves wants what the next one takes in.
        {
            std::lock_guard<std::mutex> flush_lock(flush_mtx_);
            receive_seal_sync(/*wait=*/true);
        }
        // And the WAL files it let go, which it leaves to their own thread (#277).
        await_wal_removals_for_test();
    }
    /// One tick, leaving its seal's sync in the background as the loop's does (#190), and its removal
    /// of WAL files (#277).
    void flush_tick_leaving_the_sync_for_test() { flush_tick(); }
    /// Returns once every removal of WAL files asked for is done (#277): what a test that reads the WAL
    /// directory after a tick waits for. Holds no engine lock.
    void await_wal_removals_for_test();
    /// Hold every removal of WAL files where it is about to begin, until the lock is let go (#277): a
    /// removal the device takes long over, on a test's schedule.
    /// The engine's lock, held by the caller until the lock it returns goes (#292): what a writer's batch
    /// holds, for a test of what waits for it and what does not. A test seam.
    [[nodiscard]] std::unique_lock<std::mutex> hold_engine_lock_for_test() {
        return std::unique_lock<std::mutex>(mtx_);
    }
    [[nodiscard]] std::unique_lock<std::mutex> hold_wal_removals_for_test() {
        return std::unique_lock<std::mutex>(wal_removing_mtx_);
    }
    /// Every unsealed block as if published `by` earlier, so that a test makes stores due by age
    /// without waiting `kSealAge` (#190 step 9).
    void age_unsealed_blocks_for_test(std::chrono::steady_clock::duration by);

    /// Hold every background seal sync numbered `from` or later after it is numbered and before its
    /// syncfs(), until a later call moves `from` past it: a sync the device takes seconds over, on a
    /// test's schedule (#190). The first sync is number 1; UINT64_MAX holds none.
    void hold_seal_syncs_from_for_test(uint64_t from) {
        {
            std::lock_guard<std::mutex> lock(seal_sync_mtx_);
            seal_sync_hold_from_ = from;
        }
        seal_sync_cv_.notify_all();
    }
    /// How many background seal syncs have finished, failed ones included (#190).
    uint64_t seal_syncs_finished_for_test() {
        std::lock_guard<std::mutex> lock(seal_sync_mtx_);
        return seal_syncs_finished_;
    }
    /// Whether a background seal sync runs, or waits to (#190).
    bool seal_sync_busy_for_test() {
        std::lock_guard<std::mutex> lock(seal_sync_mtx_);
        return seal_sync_running_ || seal_sync_asked_.has_value();
    }

    /// Hold `flush_mtx_` until the returned lock goes: no tick and no `FLUSH` runs meanwhile, which is
    /// how a test stands for a flush that is stuck - on a device, say - without the flush loop being
    /// told anything. Release it before `close()`, which needs it. A test seam.
    [[nodiscard]] std::unique_lock<std::mutex> hold_flush_for_test() {
        return std::unique_lock<std::mutex>(flush_mtx_);
    }

    /// Write no version vector into the WAL from now on: a restart then learns what it holds from the
    /// segments and the replay alone, as after a crash between a seal's sync and the vector that goes
    /// with it. Tests used a vector too large to write for this until #177 made every vector
    /// writable. A test seam.
    /// Called on the sealing thread as a call of `write_seals()` begins, with no engine lock held
    /// by the engine: what a test uses to write while a snapshot's seals are being written (#34).
    ///
    /// Set under `flush_mtx_`, which every caller of the hook holds, so that a tick never calls a hook
    /// being replaced: ThreadSanitizer reported exactly that of the hook below on 18 October, a test
    /// clearing it while a flush tick called it (#255). Not while the caller holds
    /// `hold_flush_for_test()`, nor from inside a hook.
    void while_sealing_for_test(std::function<void()> hook) {
        std::lock_guard<std::mutex> no_flush(flush_mtx_);
        while_sealing_for_test_ = std::move(hook);
    }

    /// Called between the two holds of `take_pending_synced()` - the rows taken, the WAL's `fsync` not
    /// yet begun - with no engine lock held: what a test uses to write while a FLUSH or a snapshot's
    /// cut syncs the WAL (#190). Set under `flush_mtx_`, for the reason above.
    void while_syncing_wal_for_test(std::function<void()> hook) {
        std::lock_guard<std::mutex> no_flush(flush_mtx_);
        while_syncing_wal_for_test_ = std::move(hook);
    }

    /// Called by a snapshot between its cut and the walk over its files (#282) - `flush_mtx_` let go,
    /// every row up to its position sealed - with no engine lock held: what a test uses to seal rows
    /// written after the cut while the snapshot has still to list its files. Set under `flush_mtx_`,
    /// and taken under it by the snapshot at the end of its cut.
    void between_snapshot_cut_and_walk_for_test(std::function<void()> hook) {
        std::lock_guard<std::mutex> no_flush(flush_mtx_);
        between_snapshot_cut_and_walk_for_test_ = std::move(hook);
    }

    void skip_vector_persistence_for_test() {
        skip_vector_persistence_.store(true, std::memory_order_relaxed);
    }

    /// Apply a delta update: WAL → SoA buffer (gap detection) → enqueue for columnar flush.
    /// Returns OB_OK on success, error code on failure.
    ob_status_t apply_delta(const DeltaUpdate& delta, const Level* levels);

    /// `apply_delta()` for an update that is the whole side (`ClientWrite::replace_side`): the
    /// side's prices it does not name are removed, by levels of quantity 0 the engine adds to it.
    /// `delta.n_levels` may be 0, which empties the side.
    ob_status_t replace_side(const DeltaUpdate& delta, const Level* levels);

    /// Apply a record streamed from a primary on the replication link.
    ///
    /// Identical to `apply_delta()` except that a record whose sequence number this node has
    /// already seen for that symbol is **dropped** rather than applied. Storage is append-only, so
    /// applying a duplicate appends its rows a second time (#101, and the half of #100 that was
    /// left unmeasured).
    ///
    /// A separate entry point rather than a condition inside `apply_delta()`, because the fact that
    /// decides it is *where the record came from* and only the caller knows that. The obvious
    /// version — drop when `sequence_number != 0`, since a client write carries zero — is false of
    /// the embedded path: `ob_apply_delta()` takes `seq` as a caller parameter and the Python
    /// client's `insert()` has it as a required argument, so an embedded user numbering their own
    /// records from 1 per symbol would have had every write after the first silently dropped.
    ///
    /// The engine already separates apply paths by origin — this one, `apply_remote_delta()` for
    /// the mesh, `apply_delta_replayed()` for WAL recovery — so this completes the set rather than
    /// adding an exception to it.
    ob_status_t apply_delta_replicated(const DeltaUpdate& delta, const Level* levels);

    /// Apply several writes - the ones a client sent in one read - under **one** acquisition of
    /// `mtx_`, with their WAL records written by one `write()` per run between rotations (stage 2b
    /// of #151, roadmap #155).
    ///
    /// Each write is treated as `apply_delta()` treats it - refused for a migrated symbol,
    /// numbered, written to the WAL before it changes anything, sent to the replicas with its
    /// position (#98), applied to the book, queued for the columnar flush, pushed to subscribers -
    /// and `outcomes[i]` says what `apply_delta()` would have returned or thrown for `writes[i]`.
    /// `apply_delta()` is this with one write, so there is one write path in this engine, not two.
    ///
    /// What one acquisition changes, and nothing else: the wait for room in the pending queue is
    /// taken **once for the batch**, with the predicate a single write uses - so the queue can pass
    /// its ceiling by the batch's rows, as one `MINSERT` passes it by its own - and a WAL write
    /// that fails refuses the write it stopped at while the ones behind it are tried again, as the
    /// next command after a refused one was (`WALWriter::append_batch()`).
    /// `outcomes` must be at least as long as `writes`.
    void apply_deltas(std::span<const ClientWrite> writes, std::span<WriteOutcome> outcomes);

    /// Execute a SQL query.
    std::string execute(std::string_view sql, RowCallback cb);

    /// As above, and report the shape of the answer in `shape` before the first row.
    std::string execute(std::string_view sql, RowCallback cb, QueryShape& shape);
    /// And a row answer's rows a batch at a time into `rows` (OB-12), and a large read taken away
    /// through `gate` (#260): `QueryEngine::execute()`.
    std::string execute(std::string_view sql, RowCallback cb, QueryShape& shape, RowAnswer* rows,
                        ReadGate* gate = nullptr);

    /// The live book for one symbol, as rows. Error string on failure, empty on success.
    ///
    /// Delegates to `QueryEngine`, which owns the live-buffer lookup. Deliberately not resolving
    /// the buffer here: a second supplier of that lookup is what the static test in
    /// `tests/test_query_live_buffer_race.cpp` refuses, because the C API had the identical race
    /// one file away and fixing only the server would have left it (#91, #92).
    std::string read_book(const std::string& symbol, const std::string& exchange,
                          uint32_t depth, RowCallback cb);

    /// Parse a SQL query.
    std::string parse(std::string_view sql, QueryAST& out);

    /// Format a QueryAST to canonical SQL.
    std::string format(const QueryAST& ast);

    /// Register a streaming subscription; returns subscription id.
    ///
    /// In force for every write applied after this returns, and a read made after it - `read_book()`
    /// - holds every write applied before. So a book taken after subscribing, and the pushes above
    /// its sequence number, miss nothing between the two (#239).
    uint64_t subscribe(std::string_view sql, RowCallback cb);

    /// The same, with a callback that takes each write's allowed rows at once (#263): the server's
    /// subscriptions, so that what it does once a call it does once a write rather than once a row.
    uint64_t subscribe_batch(std::string_view sql, BatchCallback cb);

    /// Unregister a streaming subscription.
    void unsubscribe(uint64_t id);

    /// Access the query engine (for advanced use).
    QueryEngine& query_engine() { return *query_engine_; }

    /// Access the metrics registry.
    MetricsRegistry& registry() { return registry_; }

    /// Whether the flush tick merges small segments (#165 part 2b): on unless `--compaction off`.
    /// Not a tuning knob - a valve on a process that rewrites what is stored. Before open().
    void set_compaction_enabled(bool enabled) { compaction_enabled_ = enabled; }

    /// Whether the books are carved out of 2 MiB regions the kernel is asked to back with huge
    /// pages (#51, `--book-huge-pages`): on unless set off, which allocates each book from the heap
    /// as before. Before the first book - a book already made stays where it is, so a later call
    /// throws std::logic_error.
    void set_book_huge_pages(bool on);
    bool book_huge_pages() const { return book_arena_ != nullptr; }
    /// The 2 MiB regions the books are in; 0 when they are the heap's.
    size_t book_arena_regions() const { return book_arena_ ? book_arena_->regions() : 0; }

    /// The format this node writes segments in (`--segment-format`): 3 unless told 2. Before open(),
    /// so that nothing - a replay's seal included - is written in the other.
    void set_segment_version(uint32_t version);
    /// What the decoded columns of format-3 segments may hold between queries (#220,
    /// `--decoded-cache-mb`): 0 holds none, and every query decodes what it reads. Off unless set -
    /// the server sets it from its configuration, 256 MiB by default.
    void set_decoded_columns_budget(size_t bytes);

    /// The threads a query's candidates are read on (#246, stage 2; `--scan-threads`): a pool made
    /// at `open()` and stopped at `close()`. 0 - the default, and the embedded engine's - makes none,
    /// and every query reads on its own thread. Before `open()`.
    void set_scan_threads(unsigned threads);
    /// The server's client loops its scan pool divides against, and the CPUs the process may use
    /// (#249) - null when the server stops.
    void set_loop_load(const LoopLoad* load, unsigned cpus);
    /// The pool's threads; 0 without one.
    unsigned scan_threads() const { return scan_pool_ ? scan_pool_->threads() : 0; }

    /// The WAL archive of point-in-time recovery (#34, `--wal-archive-dir`; spec
    /// `point-in-time-recovery`). Before open(): every WAL file this node closes is copied into
    /// `<dir>/<WAL identity>/`, retention removes no file the archive does not hold, and a file that
    /// has held a record for `interval_s` seconds is rotated so that it gets there. An empty `dir` is
    /// no archive, and the engine as before. The caller keeps the archive outside the data and WAL
    /// directories (`wal_archive_dir_problem()`).
    void set_wal_archive(std::string dir, uint32_t interval_s);
    /// The archiver, null without an archive.
    const WalArchiver* wal_archiver() const { return wal_archiver_.get(); }

    /// How many rows of a symbol a seal takes in before it writes a summary of its book (#233,
    /// `book_summary.hpp`): the most rows a book read applies after one. 0 writes none, and every
    /// read composes the symbol's rows from the first. A deep book waits longer, so that a summary
    /// is never most of what it summarises: `kBookSummaryRowsPerPrice` rows a price it held last.
    static constexpr uint64_t kDefaultBookSummaryRows = 65'536;
    static constexpr uint64_t kBookSummaryRowsPerPrice = 32;
    void set_book_summary_rows(uint64_t rows) { book_summary_rows_ = rows; }
    uint64_t book_summary_rows() const { return book_summary_rows_; }
    /// The store queries read, for what only it can say: the summaries a symbol has, what a read
    /// started from.
    const ColumnarStore& store() const { return combined_store_; }

    DecodedColumnsBudget::Stats decoded_columns_stats() const {
        return combined_store_.decoded_columns_stats();
    }
    /// How segments are written: a seal's, and a merge's (segment format v3, design §3).
    void set_segment_formats(const ColumnarStore::SegmentFormat& seal,
                             const ColumnarStore::SegmentFormat& merge);
    const ColumnarStore::SegmentFormat& seal_format() const { return seal_format_; }
    const ColumnarStore::SegmentFormat& merge_format() const { return merge_format_; }

    /// Whether writes are admitted at the rate the device takes once a flush tick shows it behind
    /// (#190 step 5): on unless `--write-admission off`.
    void set_write_admission_enabled(bool enabled) { admission_.set_enabled(enabled); }

    /// The admission controller, for a test to show it a tick without a slow device.
    AdmissionController& admission_for_test() { return admission_; }
    SyncBudget& sync_budget_for_test() { return sync_budget_; }

    /// How long the WAL sync in flight has run, or nothing while none is (#190 step 9): what a
    /// refusal for want of room says, and what a test reads while it holds a sync.
    std::optional<std::chrono::steady_clock::duration> wal_sync_running_for() const;

    /// The line a write refused for want of room is logged with: with a WAL sync running, that the
    /// device is slower than the writes; without one, that the flush cannot make progress (#190
    /// step 9). A function of its inputs so that a test can read it without a five-second wait.
    static std::string room_refusal_reason(
        std::optional<std::chrono::steady_clock::duration> sync_running_for, uint64_t sync_bytes);

    /// Keep every segment's files where they are for as long as the returned handle lives (#165 part
    /// 2b): while one is held, the tick neither merges segments nor sweeps retention. A snapshot
    /// takes one before its flush, and whoever sends it holds it until the transfer ends - the
    /// manifest names files, and a merge or a sweep removing one mid-transfer failed it, and the
    /// replica started again.
    std::shared_ptr<const void> pin_segment_files();

    /// Whether the last checkpoint vouches for a segment found at open (#160, #165 part 2a); one it
    /// does not is removed there and its rows rebuilt from the WAL. Pure, so the rule is tested
    /// without staging a crash:
    ///   - a segment of another WAL - a snapshot's, a migration's - is not this log's to judge;
    ///   - a checkpoint naming a seal epoch vouches for the segments sealed at or before it;
    ///   - one naming only a position vouches for the segments at or before that position;
    ///   - one that says nothing, or a log whose first files retention took, vouches for every one.
    static bool segment_vouched_for(const SegmentMeta& meta,
                                    const WALReplayer::LastCheckpoint& last,
                                    uint64_t local_wal_identity);

    /// When a store's drained rows are sealed into a segment (#165 part 2a): enough rows, or old
    /// enough - those due by rows first and then those due by age, each oldest first - and a tick
    /// takes **its share** - at most `kSealsPerTick` stores, and after the first no more rows than
    /// the tick's share, which is a quarter more than it drained or `kSealRows`, whichever is more -
    /// so stores that come due together are spread over ticks rather than sealed in one; and, while
    /// every store's rows together are over the budget, the largest of them past both limits until
    /// the rest are not. Constants, not flags: nothing yet says an operator has a reason to turn
    /// them.
    ///
    /// By rows before by age, and the largest over the budget, because both limits are about memory
    /// and a store of one row holds none: taken oldest first throughout, thousands of one-row stores
    /// due by age held the stores due by rows behind the per-tick limit until the budget, and the
    /// budget then sealed them all in one tick to free the few that held the rows (#205).
    ///
    /// A quarter more than it drained, because a share of exactly that keeps any backlog it finds:
    /// what comes due each tick is what was drained, so stores the first wave deferred stayed
    /// deferred - sealed four or five ticks late, 2.5-3.2 M rows waiting - for as long as it ran.
    ///
    /// The share is measured. Without it, sixteen stores taking ~62 500 rows a tick at four
    /// pipelining connections on the m9g.xlarge came due together every other tick - 39 sealing
    /// ticks of 79, strictly alternating, read from the tick's DEBUG lines - and a sealing tick,
    /// ~1.45 M rows written in 21 ms and synced in 39, took about as long as the four connections
    /// take to fill the pending queue's million rows.
    static constexpr size_t kSealRows = 65'536;
    static constexpr std::chrono::milliseconds kSealAge{10'000};
    static constexpr size_t kUnsealedRowsBudget = 4'000'000;
    static constexpr size_t kSealsPerTick = 64;
    /// One seal by age for every this many rows a tick drains while the device is the bottleneck
    /// (`AgeSealCredit`), so that their files take 3-6% of what the device writes. A seal's files
    /// cost the device about 16 kB whatever their rows - 14-19 kB on XFS on the m9g.xlarge's EBS
    /// volume - and 8 192 rows are 280-510 kB of WAL, at 34-62 bytes a row from ten levels a record
    /// to one.
    static constexpr size_t kRowsPerAgeSeal = 8'192;
    /// What FLUSH, close(), a snapshot and a store's own seal say they drained: they take every
    /// store, and no share limits them.
    static constexpr size_t kNoRowLimit = std::numeric_limits<size_t>::max();

    /// One store's standing for a seal: its rows in blocks, and when its oldest block was published.
    struct SealCandidate {
        size_t rows{0};
        std::chrono::steady_clock::time_point oldest{};
    };
    enum class SealReason { kAll, kRows, kAge, kBudget };
    struct SealPick {
        size_t index{0};
        SealReason why{SealReason::kAll};
    };
    /// The policy above, as a function of its inputs alone, so it is tested without a clock:
    /// `candidates` oldest first, and the picks in the same order. `seal_all` is FLUSH, close() and
    /// a snapshot, which take every one. `drained_rows` is what the tick drained, and its share is
    /// a quarter more rows or `kSealRows`, whichever is more - so a tick that drained little still seals
    /// small stores due by age in bulk. Below the budget a due store after the first is taken only
    /// while the rows picked stay within the share - a younger one that fits after an older one
    /// that does not, so the share is filled - and the first due store is always taken, the oldest
    /// due by rows if there is one, so none waits behind a share it is bigger than. No more than
    /// `by_age_limit` stores due by age are taken, those the budget took counted among them, and
    /// nothing else is limited by it (`AgeSealCredit`).
    static std::vector<SealPick> pick_seals(const std::vector<SealCandidate>& candidates,
                                            std::chrono::steady_clock::time_point now,
                                            bool seal_all, size_t drained_rows,
                                            size_t by_age_limit = kSealsPerTick);

    /// The seals by age a tick may make (#190 step 9). While admission is in force - the device
    /// takes less than the writers bring - the rows a tick drains pay for them: one for every
    /// `kRowsPerAgeSeal`, what a tick does not use kept for the next, and no more than
    /// `kSealsPerTick` held. While it is not, a tick may make `kSealsPerTick`, as every tick could
    /// before, and the credit stands full for when it is. Seals by rows and for the budget are not
    /// paid for: they bound memory, and a store due by age alone holds little of it.
    ///
    /// Why the rows a tick drains and not the ticks. A store due by age has waited `kSealAge`
    /// already, and how much longer it waits costs only the WAL it keeps, while its seal costs the
    /// device a segment's files whatever its rows. At a write limit a tick lasts as long as its WAL
    /// sync: about a second on master, where each sync took a second's writes, and about 250 ms with
    /// the WAL budget. With `kSealsPerTick` a tick, the budget's ticks sealed four times as many
    /// stores by age - at 10 MB/s all 4 000 one-row stores a round's prefill left, where master
    /// sealed 1 443-2 979 of them before the round ended - and the device took 42 bytes a level
    /// against 39.5, with 6% fewer levels a second (`diag10e/`). The rows drained are what the device
    /// took whatever the ticks, so the seals they pay for are too.
    ///
    /// Why not a clock. With a tick's seals of what is due paced to once a second, an unthrottled
    /// node's busy stores grew past the unsealed-rows budget, which sealed 1.2 M rows in one tick; a
    /// tick then took 528 ms, admission began, and the node took half the levels a second master
    /// did (`d3-unthrottled/`).
    ///
    /// Pure: `choose_seals()` says what it allowed.
    class AgeSealCredit {
    public:
        /// Before a tick's seals: the rows it drained earn its seals by age while `device_bound`.
        void earn(bool device_bound, size_t drained_rows);
        /// What the tick may seal by age.
        size_t allowance() const;
        /// After it sealed `n` stores by age.
        void spend(size_t n);

    private:
        static constexpr size_t kFull = kSealsPerTick * kRowsPerAgeSeal;
        bool   device_bound_{false};
        size_t rows_{kFull};
    };

    /// Engine-level statistics for monitoring.
    struct Stats {
        size_t   pending_rows;       ///< rows waiting for columnar flush
        size_t   wal_file_index;     ///< current WAL file index
        size_t   segment_count;      ///< total columnar segments
        size_t   symbol_count;       ///< number of tracked symbols
        uint64_t flush_interval_ns;  ///< configured flush interval

        // Replication (primary) — Requirements 5.1, 5.2
        struct ReplicaMetrics {
            std::string address;
            uint32_t    confirmed_file;
            size_t      confirmed_offset;
            /// Bytes this replica is behind, valid only when `lag_known`.
            ///
            /// The pair rather than a sentinel: zero is a real answer here — a replica that is
            /// caught up is zero bytes behind — so a zero standing in for "cannot be measured"
            /// would be the defect #123 is about, said a second way. `bytes_since()` cannot
            /// answer when a WAL file between the two positions is gone, which retention should
            /// never allow for a connected replica and which therefore means that replica can no
            /// longer catch up from this log.
            uint64_t    lag_bytes;
            bool        lag_known;
        };
        std::vector<ReplicaMetrics> replicas;

        // Replication (replica) — Requirements 5.3
        bool     is_replica{false};
        uint32_t repl_confirmed_file{0};
        size_t   repl_confirmed_offset{0};
        uint64_t repl_records_replayed{0};
        bool     repl_connected{false};

        // Joining a stream (#215): the store was replaced to follow it, and the primary has not
        // said the catch-up ended.
        bool        joining{false};
        uint64_t    joining_stream_id{0};
        uint64_t    joining_since_ns{0};
        std::string joining_reason;

        // Snapshot bootstrap state
        bool     bootstrapping{false};
        size_t   snapshot_bytes_received{0};
        size_t   snapshot_bytes_total{0};
        bool     snapshot_active{false};  // primary: snapshot transfer in progress

        // Failover state
        NodeRole    node_role{NodeRole::STANDALONE};
        uint64_t    current_epoch{0};
        std::string primary_address;
        int64_t     lease_ttl_remaining{0};

        // Compression metrics
        uint64_t compress_bytes_in{0};   // total pre-compression bytes
        uint64_t compress_bytes_out{0};  // total post-compression bytes

        // TTL / data retention metrics
        uint64_t ttl_hours{0};              // configured TTL (0 = disabled)
        uint64_t ttl_segments_deleted{0};   // cumulative segments deleted
        uint64_t ttl_bytes_reclaimed{0};    // cumulative bytes reclaimed

        // Flush integrity: segments refused as already indexed. Non-zero means two
        // flush paths raced; rows would have been scanned twice.
        uint64_t segment_merge_refused{0};

        // Sharding metrics
        std::string shard_id;                // empty = non-sharded
        std::string shard_status;            // "active", "joining", "draining"
        size_t      shard_symbols_count{0};
        uint64_t    shard_map_version{0};

        // Migration metrics
        bool        migration_in_progress{false};
        std::string migration_symbol;
        std::string migration_target_shard;
        uint8_t     migration_progress_pct{0};

        // Routing errors
        uint64_t    shard_routing_errors{0};

        // Multi-master metrics
        uint16_t    mm_node_id{0};
        size_t      mm_peer_count{0};
        size_t      mm_connected_peers{0};
        uint64_t    mm_conflicts_total{0};
        uint64_t    mm_anti_entropy_runs{0};
        /// Repairs the scheduler actually completed. Reported alongside the run count so a
        /// reader can tell "ran and found nothing" from "never ran" — tcp_server.cpp used to
        /// hardcode this to 0 with a comment saying it was unavailable.
        uint64_t    mm_anti_entropy_repairs{0};
        uint64_t    mm_hlc_physical_ns{0};
        uint16_t    mm_hlc_logical{0};
        int64_t     mm_hlc_drift_ns{0};
    };

    /// Collect current engine statistics (thread-safe, acquires mtx_).
    /// Bytes the WAL has written since `from`, or `nullopt` when a file in between is gone.
    ///
    /// Exposed so that `ReplicationManager` can publish the same number `stats()` reports rather
    /// than keeping a second answer beside it — two ways of computing one quantity is how #118
    /// produced a lag that was not one, and #123 is the same question one layer down.
    std::optional<uint64_t> wal_bytes_since(WalPosition from) const {
        return wal_.bytes_since(from);
    }

    Stats stats();

    /// Create a consistent snapshot: flush pending rows, capture WAL position,
    /// enumerate segment files with CRC32C checksums.
    /// Returns the manifest. Writes snapshot_manifest.json to data dir.
    SnapshotManifest create_snapshot();

    /// A snapshot plus what the sender holds, captured together. Defined in snapshot.hpp so
    /// that multi_master.hpp and replication.hpp can hold fields of it; the alias keeps every
    /// existing `Engine::SnapshotWithSequenceState` spelling working.
    using SnapshotWithSequenceState = ob::SnapshotWithSequenceState;

    /// The same snapshot, with the sequence state a receiver needs to declare frontiers from it.
    ///
    /// Both halves come out of the *same* critical section as the flush, and that is the whole
    /// point of a separate method. A vector exported afterwards can claim a number that landed
    /// after the flush and is therefore in no snapshot file — the receiver would then declare a
    /// frontier over a hole. Exported before, it claims less than the files hold, and a redelivery
    /// of the difference appends the rows a second time. The held set closes the remaining gap
    /// exactly: the numbers above the frontier that we do hold are listed, so a redelivery of any
    /// of them meets `has_seen()`.
    ///
    /// `Skip` lists the files with their sizes, under the same pin, and reads none of them (#34).
    SnapshotWithSequenceState create_snapshot_with_sequence_state(
        SnapshotChecksums checksums = SnapshotChecksums::Compute);

    /// Replace this node's sequence state with a snapshot sender's.
    ///
    /// Only legitimate straight after `install_snapshot()` or `adopt_store_on_disk()`, because it
    /// resets: our contents are now the sender's contents, so our frontiers must be the sender's
    /// frontiers and nothing else. The third such moment is `restore_backup()` (#34): straight after
    /// `open()` on a fresh WAL, over segments copied from a backup, whose sender is the node that
    /// took it.
    void adopt_snapshot_sequence_state(const std::vector<SequenceTracker::VectorEntry>& vector,
                                       const std::vector<SequenceTracker::HeldRanges>& held);

    /// Install a received snapshot: the staged files **replace** this node's columnar store, and
    /// the in-memory state that described the old one is discarded.
    ///
    /// This is the whole of what "bootstrap from a snapshot" means, in one call, because the
    /// defect it closes was that it used to be two and the first one did not exist (#142). Each
    /// installer renamed the received files into the data directory and removed nothing, then
    /// called a function named `load_snapshot` which cleared **memory** and rebuilt the index
    /// from whatever was on disk — so a replica that had flushed a *prefix* of a symbol kept its
    /// own segment beside the arriving one and answered with both. The name described the
    /// caller's intention rather than what the function did.
    [[nodiscard]] bool install_snapshot(const std::string& staging_dir,
                                        const SnapshotManifest& manifest);

    /// Discard the in-memory store and re-read the index from whatever is on disk.
    ///
    /// Note what this does **not** do: it does not touch the files. It is the second half of
    /// `install_snapshot()`, exposed because a test that wants the buffers cleared has no
    /// snapshot to install — and named for what it does, so that no caller can mistake it for an
    /// install again.
    void adopt_store_on_disk();

    /// Returns true if the replica is currently bootstrapping from a snapshot.
    ///
    /// From the engine's own flag, which the replication client keeps (#254): every read and write
    /// asks this on an io thread, and it used to ask the client through `repl_client_`, which the
    /// failover thread replaces under `mtx_` - `demote_to_replica()` builds a client and
    /// `promote_to_primary()` destroys it. ThreadSanitizer reported the read of a client being
    /// built in the integration battery; a client destroyed under the same read is a use after free.
    bool is_bootstrapping() const;

    /// The replication client's bootstrap, kept for `is_bootstrapping()`: set when a client begins
    /// installing a snapshot and cleared wherever it stops, by `ReplicationClient` alone (#254).
    void set_replica_bootstrapping(bool bootstrapping);

    /// True when this node holds nothing at all: no sequence state, no stored segment, no
    /// pending row.
    ///
    /// The gate on requesting a multi-master snapshot, and deliberately stricter than "we are
    /// behind": installing a snapshot *discards* local contents, so a node with data of its own
    /// must never ask for one automatically. Reads the tracker rather than
    /// `export_version_vector()`, whose cache is a flush interval stale — long enough for a node
    /// that has just accepted writes to look empty.
    /// Not const: `mtx_` is not mutable, the same reason `above_frontier_size()` is not const.
    bool holds_no_data();

    // ── Symbol migration (sharding) ───────────────────────────────────────────

    /// Create a snapshot containing only data for one symbol.
    /// Used during symbol migration between shards.
    SnapshotManifest create_symbol_snapshot(const std::string& symbol_key);

    /// Load a symbol snapshot received from another shard.
    void load_symbol_snapshot(const std::string& symbol_key,
                              const SnapshotManifest& manifest);

    /// Get WAL delta for a symbol from a given position.
    std::vector<uint8_t> get_symbol_wal_delta(const std::string& symbol_key,
                                               uint32_t from_file,
                                               size_t from_offset);

    /// Check if a symbol has been migrated (reject writes after switchover). Under the engine's
    /// lock, which a migration marks it under: the check that read it without was a race (#196).
    bool is_symbol_migrated(const std::string& symbol_key);

    /// Mark a symbol as migrated (after atomic ShardMap update).
    void mark_symbol_migrated(const std::string& symbol_key);

    // ── A symbol moved to another shard with its rows (#196) ──────────────────────────────────

    /// Refuse the symbol's writes with OB_ERR_MOVING, which a client tries again, while a migration
    /// copies it. Checked under the engine's lock with the WAL append, where the migrated check is,
    /// so no write gets past it - one checked outside the lock could be taken after the migration's
    /// last copy, answered OK here and never reach the other shard.
    void freeze_symbol(const std::string& symbol_key);
    void thaw_symbol(const std::string& symbol_key);
    bool is_symbol_frozen(const std::string& symbol_key);

    /// Seal what this node holds of the symbol and list its segments: after it nothing of the symbol
    /// waits in the queue or in a block - what a migration copies. The segments are written without
    /// the engine's lock, as a tick writes its seals, so the other symbols' writers do not wait for
    /// them; nothing claims them before a tick's sync does.
    std::vector<SegmentMeta> seal_symbol(const std::string& symbol_key);

    /// Every row of one segment, in the order it holds them. False when it cannot be read whole.
    bool read_symbol_segment(const SegmentMeta& meta,
                             const std::function<void(const SnapshotRow&)>& cb) const;

    /// Whether this node holds any row of the symbol - in a segment, a block or its live book. A
    /// shard adopts only a symbol it holds nothing of, so a migration tried again after one that
    /// failed stores nothing twice.
    bool holds_symbol(const std::string& symbol_key);

    /// Remove every row of the symbol - its segments, the merges of them, its store, its live book -
    /// when an adoption is abandoned, and for good: everything is sealed and synced first, and a
    /// checkpoint past the symbol's last record appended, so a restart replays none of its records.
    /// The caller sees to it that nothing writes the symbol: this shard neither owns nor adopts it.
    /// Throws, having removed nothing, while a snapshot's pin holds the files (it names them to a
    /// replica) and after a failed sync froze the checkpoints (a restart replays from before them).
    /// Returns the segments removed.
    size_t drop_symbol(const std::string& symbol_key);

    /// The target's half of a migration (#196). begin_adoption() lets this node store writes of a
    /// symbol its shard does not own - the ones taken on the adoption it returns
    /// (`ClientWrite::adoption`) - and returns 0, beginning nothing, when this node holds a row of
    /// the symbol already: a migration tried again would store it twice. It forgets that the symbol
    /// was migrated away from here, if it was: it is coming back. end_adoption(): the map names this
    /// shard now, and its writes are taken as any owner's. abandon_adoption(): the adoption ends, a
    /// write taken on it is refused from then on (`OB_ERR_NOT_OWNER`), and every row of the symbol
    /// is dropped (drop_symbol(), which may throw).
    uint64_t begin_adoption(const std::string& symbol_key);
    void     end_adoption(const std::string& symbol_key);
    size_t   abandon_adoption(const std::string& symbol_key);

    /// Access the base data directory path.
    const std::string& base_dir() const { return base_dir_; }
    /// Where the WAL files and `wal_identity` live: the data directory unless `--wal-dir` names one
    /// of its own (#186).
    const std::string& wal_dir() const { return wal_dir_; }

    /// This node's number in a mesh, 0 outside one; and its name for the coordinator, empty without
    /// one. What a backup's description says about the node that took it (#34).
    uint16_t mm_node_id() const { return mm_config_.enabled ? mm_config_.node_id : 0; }
    const std::string& coordinator_node_id() const { return failover_config_.coordinator.node_id; }

    // ── Failover / role management ────────────────────────────────────────────

    /// RoleTransitionHandler overrides.
    void promote_to_primary(const EpochValue& new_epoch) override;
    void demote_to_replica(const std::string& new_primary_address) override;
    std::optional<StreamPosition> step_down_for_handover() override;
    std::optional<StreamPosition> replicated_position() override;

    /// Whether this node is joining a stream it does not hold yet (#215): read from
    /// `joining_path()` on every call, so an operator who removes the file lets the node stand at
    /// the failover monitor's next attempt. A file that cannot be parsed is joining, with reason
    /// "unreadable" - not knowing is not a reason to stand.
    std::optional<JoiningStream> joining_stream() override;

    /// Record, durably, that this node is giving up its store to follow `stream_id` (#215):
    /// written with `write_file_atomically()` before anything is removed, so a node that has lost
    /// its data always knows it. Throws when the record cannot be written - the caller then
    /// replaces nothing, because a node without the record must not be a node without its data.
    void begin_joining(uint64_t stream_id, const char* reason);

    /// This node is no longer joining `stream_id`, for the reason `how` says - the primary said the
    /// catch-up ended, or the primary is one that never says so: remove the record durably. A
    /// removal that fails is a WARN rather than a throw - the record left behind keeps this node
    /// from standing until the next end of a catch-up, which is the safe direction (#215).
    void end_joining(uint64_t stream_id, const std::string& how);

    /// Where the joining record lives: `repl_joining.txt` beside `repl_state.txt`.
    std::string joining_path() const { return base_dir_ + "/repl_joining.txt"; }

    /// Throw away everything this node holds, so a stream can be replayed into it from zero.
    ///
    /// Clears the buffers and the pending queue, closes the columnar store, deletes every segment
    /// directory on disk and reopens the store empty. The WAL files are left alone.
    ///
    /// **Caller must hold neither `flush_mtx_` nor `mtx_`**: this takes both, in that order
    /// (pitfall 10). Called from the replication client's own thread, which is the only place that
    /// knows whether it has to happen - `demote_to_replica()` used to call it and no longer does
    /// (#101), because a role change is not evidence about what this node holds.
    ///
    /// It is only correct where the position this node saved is discarded with it. Doing one
    /// without the other leaves a replica asking to resume from a position whose data it has just
    /// deleted - so the one caller zeroes the position and writes it down before asking for
    /// anything.
    void discard_local_data_for_resync();

    std::pair<uint32_t, size_t> get_wal_position() const override;

    /// Identity of the WAL this node writes (#101). Non-zero from the moment `open()` returns.
    ///
    /// No lock: written once in `open()`, before any thread that could read it exists. A replica
    /// compares the one its primary announces against the one it saved, and a data directory
    /// restored from scratch has a different one even at the same address - which is the case
    /// requirement 4.3 exists for.
    uint64_t wal_identity() const { return wal_identity_.load(std::memory_order_relaxed); }

    EpochValue get_current_epoch() const override;
    void truncate_and_rebootstrap(const EpochValue& new_epoch,
                                  const std::string& primary_address) override;

    /// Get current node role.
    NodeRole node_role() const;

    /// Get current epoch value.
    uint64_t current_epoch() const;

    /// Remember an epoch a primary announced, if it is newer than the one this node knows (#103).
    ///
    /// **Never lowers.** The epoch is a fact about the cluster and it only ever moves forward, so
    /// the guards that stand on it - `ERR STALE_PRIMARY` on the primary, the replica's own record
    /// filter - are only worth anything if this number cannot be talked down. The consequence is
    /// named rather than avoided: a data directory carrying a higher epoch than the cluster it is
    /// pointed at refuses to follow it, and `docs/operations.md` covers the two ways to read that.
    ///
    /// Called from the replication client's receive thread; the store is a CAS loop rather than a
    /// compare-then-store so a concurrent promotion cannot be overwritten by a lower number.
    void note_primary_epoch(uint64_t epoch);

    /// Handle ROLE command — returns wire-protocol response.
    std::string handle_role_command() const;

    /// Handle FAILOVER command — returns wire-protocol response.
    std::string handle_failover_command(const std::string& target_node_id);

    /// Whether the server refuses client writes as a replica: `--read-only` at the start, then every
    /// role transition. The engine owns it because the engine is what toggles it; it used to hold a
    /// raw pointer into the server's storage instead, valid for as long as the server's member
    /// order and destructor said so, and reported by CodeQL as `cpp/stack-address-escape`.
    void set_read_only(bool read_only);
    bool read_only() const { return read_only_.load(std::memory_order_acquire); }

    // ── Multi-master replication ──────────────────────────────────────────────

    /// Apply a delta update in multi-master mode: HLC tick → WAL append with
    /// origin → conflict resolver update → SoA buffer apply → broadcast → enqueue.
    ob_status_t apply_delta_mm(const DeltaUpdate& delta, const Level* levels);

    /// `apply_deltas()` in multi-master mode: `apply_delta_mm()` per write - each with its own HLC
    /// tick, in order - and the peers told after `mtx_` is released, in the order of the writes
    /// (#80). `apply_delta_mm()` is this with one write.
    void apply_deltas_mm(std::span<const ClientWrite> writes, std::span<WriteOutcome> outcomes);

    /// Apply a remote delta received from a peer node.  Performs loop prevention,
    /// HLC merge, per-level conflict resolution, and WAL append with original origin.
    /// Does NOT re-broadcast (single-hop propagation).
    ob_status_t apply_remote_delta(const DeltaUpdate& delta, const Level* levels,
                                   uint16_t origin_node_id,
                                   const HLCTimestamp& remote_hlc);

    /// What this node holds, per (symbol, origin), for a peer's catch-up decision.
    ///
    /// Served from a cache refreshed at flush time, and deliberately not from the tracker:
    /// MultiMasterManager calls this from its io_loop while holding its own mutex, and the
    /// write path takes the engine mutex before MM's. Reaching into the tracker here would
    /// close that cycle — measured as a node that stopped answering writes entirely.
    ///
    /// A stale cache understates what we hold, so a peer sends more than it needs to and the
    /// duplicates are dropped on arrival. The staleness window is one flush interval. And it
    /// understates what a peer **lacks** - the direction that costs: compared with a copy
    /// without the writes a returning peer missed, the peer holds everything, so the mesh manager
    /// does not conclude that from a copy behind the tracker (`covers`, #180 part D).
    /// How many sequence numbers from `origin` are held above the frontier for this symbol key.
    ///
    /// A test seam, and a diagnostic: a non-zero count means this node has seen records it cannot
    /// yet claim contiguity for, which is exactly the state a restart used to lose (#75).
    std::size_t above_frontier_size(const std::string& key, uint16_t origin);

    ///
    /// `covers`, when given, is the tracker's `listings()` the copy reaches: a copy is exact when
    /// `frontier_listings()` is not past it, and a peer's vector compared with one that is behind
    /// can be judged to hold writes it missed (#180 part D).
    std::vector<SequenceTracker::VectorEntry> export_version_vector(std::size_t limit,
                                                                    bool& truncated,
                                                                    uint64_t* covers = nullptr) const;

    /// The tracker's `SequenceTracker::listings()` now: readable without `mtx_`, and so from under
    /// the mesh manager's lock, which `export_version_vector()` is for (#180 part D).
    uint64_t frontier_listings() const { return seq_tracker_.listings(); }

    /// The `covers` of `export_version_vector()` without the copy: what the mesh manager waits
    /// for when a decision was put off until the copy caught up. Under `vector_cache_mtx_` only.
    uint64_t version_vector_covers() const;

    /// Ask for the tick that brings the copy of the vector up to date, now rather than at the end
    /// of the interval: what a mesh decision put off until the copy catches up asks for (#180 part
    /// D), so that the wait is a tick's work and not up to `--flush-interval-ms` of nothing - and not
    /// the grace after which it gives up waiting. Callable from under the mesh manager's lock: all it
    /// takes is `flush_stop_mtx_`, a leaf.
    void request_vector_refresh() { request_flush(); }

    /// Get the HLC clock (nullptr if multi-master is not enabled).
    HybridLogicalClock* hlc() const { return hlc_.get(); }

    /// Get the MultiMasterManager (nullptr if multi-master is not enabled).
    MultiMasterManager* multi_master_manager() const { return mm_mgr_.get(); }

    /// Check if this engine is running in multi-master mode.
    bool is_multi_master() const { return mm_config_.enabled; }

private:
    std::string base_dir_;
    /// Where the WAL lives (#186). Before `wal_`, which opens its first file as it is built, because
    /// the refusals that keep a moved WAL from being a lost one run as this is resolved.
    std::string wal_dir_;
    uint64_t    flush_interval_ns_;
    /// The policy the WAL was given, kept here as well because it decides a second thing: whether a
    /// flush syncs the segments it wrote (#160). `none` promises nothing after a power cut, so it
    /// does not pay for a sync; `every` and `interval` do, or a checkpoint would claim rows the
    /// device never received.
    const FsyncPolicy fsync_policy_;

    // Subsystems (order matters for construction/destruction)
    WALWriter         wal_;
    AggregationEngine agg_;
    MetricsRegistry   registry_;

    // Per-symbol SoABuffers
    // `shared_ptr` and not `unique_ptr`, so a query can hold a buffer alive across the snapshot
    // install that clears this map (#92). `live_ptrs_` used to sit beside it as a raw-pointer
    // index of the same keys, populated and cleared in the same three places; one map cannot
    // disagree with itself.
    struct LiveBook {
        std::shared_ptr<SoABuffer> buffer;
        /// The name of the pair that made the book, from `row_names_` (#270): what a write of that
        /// pair hands `RowNames::of()` as the name it expects, so that finding it hashes nothing.
        const RowName* name{nullptr};
    };
    std::unordered_map<std::string, LiveBook> buffers_;
    /// The map's own lock, for a read that finds a book without `mtx_` (#292): a BOOK took the engine's
    /// lock to look its book up, so it waited for a writer's batch - its WAL append and its levels - and
    /// beside a pipelined ingest its p99 was 66-72 us where a PING's was 14 (the m9g.xlarge). A book is
    /// read through its seqlock either way; what the lookup needs is that the map does not change under
    /// it. Every change of the map - a book made, a symbol dropped, the map cleared - holds `mtx_` and
    /// takes this exclusively after it, never the other way; a read holding `mtx_` needs nothing more.
    mutable std::shared_mutex books_mtx_;

    /// The names the pending rows carry (#270), one per (symbol, exchange) pair that ever had a row,
    /// never freed while the engine lives. Made under `mtx_`; a name is read without it.
    RowNames row_names_;
    // Where a new book's memory comes from (#51): this arena, or the heap when it is null.
    std::shared_ptr<BookArena> book_arena_ = std::make_shared<BookArena>(/*huge_pages=*/true);

    // Per-symbol ColumnarStores
    std::unordered_map<std::string, std::unique_ptr<ColumnarStore>> stores_;

    // Combined store used by QueryEngine for scanning
    ColumnarStore combined_store_;

    /// Rows drained and published as blocks, waiting for their store's seal (#165 part 2a), oldest
    /// first. A tick used to write a segment for every symbol with a row since the last one - at 256
    /// symbols ~2 000 files and a syncfs() a tick, 84.7% of the flush thread in the kernel - so a
    /// node gained a segment per active symbol per tick. Keyed by the store, whose pointer is stable
    /// under `flush_mtx_`, which every path that drains, seals or replaces the stores holds; only
    /// they touch this. `unsealed_rows_` is its total, for the readers that hold only mtx_.
    struct UnsealedBlock {
        std::shared_ptr<const RowBlock> block;
        /// Every row's record is at or after `wal_from` and before `wal_to`, the drain's position.
        /// A checkpoint may not claim `wal_from` while the block waits; the segment it seals into
        /// records `wal_to`, like every segment's position since #63.
        WalPosition wal_from{};
        WalPosition wal_to{};
        std::chrono::steady_clock::time_point published{};
    };
    struct Unsealed {
        std::deque<UnsealedBlock> blocks;
        size_t rows{0};
    };
    std::unordered_map<ColumnarStore*, Unsealed> unsealed_;
    std::atomic<size_t> unsealed_rows_{0};
    /// How many rows each store's last block held, reserved for its next one, so a busy store's
    /// block is not grown - its rows copied again each time - on the way to its size. Under
    /// `flush_mtx_`, like `unsealed_`, and cleared wherever the stores are.
    std::unordered_map<ColumnarStore*, size_t> block_rows_hint_;
    /// The rows the last drain that finished took, which the next scales its blocks' reservations by
    /// (#281); 0 before the first. The drain's own, under `flush_mtx_`.
    size_t last_drain_rows_{0};
    /// Where a sealed block's rows go back to and a drain takes them from (#165 part 2a); a
    /// drain takes about the pending queue's ceiling at most, so that is what is kept spare.
    std::shared_ptr<RowBufferPool> block_rows_pool_ = std::make_shared<RowBufferPool>(MAX_PENDING_ROWS);
    /// The column buffers every seal writes through, lent to its store for the seal (#165 part 2a).
    /// Under `flush_mtx_`, which every seal holds - and so does every merge (#165 part 2b).
    ColumnarStore::ColumnBuffers seal_buffers_;
    LogEpisode unsealed_budget_episode_{};

    // ── Compaction (#165 part 2b) ─────────────────────────────────────────────
    //
    // Every field below is the flush thread's, under `flush_mtx_`, unless it says otherwise. A merge
    // moves through five steps across ticks - written, synced, published, synced, inputs removed -
    // and each field is one step's list.
    bool compaction_enabled_{true};
    // A seal - what queries read most - writes LZ4 or nothing, reusing its store's last choice and
    // searching every sixteenth segment; a merge searches always and takes ZSTD where it saves 10%
    // over LZ4, since what it writes is what stays (segment format v3, design §3). Measured
    // choices, not guesses: smart-data-engine-workspace/specs/segment-format-v3/.
    ColumnarStore::SegmentFormat seal_format_{ColumnarStore::SegmentFormat::seal()};
    ColumnarStore::SegmentFormat merge_format_{ColumnarStore::SegmentFormat::merge()};

    /// Writes admitted at the rate the device takes (#190 step 5). Its interval is the flush
    /// interval, declared above and so initialised before this.
    AdmissionController admission_{AdmissionController::for_interval(std::chrono::nanoseconds(flush_interval_ns_))};

    /// How much WAL may wait for a sync before a writer waits for one (#190 step 9): the backlog a
    /// sync has to write, bounded before admission knows the device's rate. Binds under
    /// `--fsync-policy interval` only.
    SyncBudget sync_budget_{SyncBudget::Config{}};

    /// Loud once when writers begin waiting for the WAL budget, once when they stop. Guarded by
    /// `mtx_`, as `backpressure_` is.
    LogEpisode wal_budget_wait_;

    /// When the WAL sync in flight began - `time_point{}` while none is - and how many bytes it
    /// writes back. Read by a refusal, which otherwise blamed a full disk or a failing `fsync` for a
    /// device that was syncing at its own rate (#190 step 9).
    std::atomic<std::chrono::steady_clock::time_point> wal_sync_started_{};
    std::atomic<uint64_t> wal_sync_bytes_{0};

    /// After a WAL sync that newly covered `bytes` in `took`: what it tells the budget, said on
    /// DEBUG and in `ob_wal_sync_budget_bytes`, and a wake-up for the writers waiting for it.
    /// Caller holds `mtx_`.
    void note_sync_for_budget(uint64_t bytes, std::chrono::steady_clock::duration took);

    /// A symbol's segments whose end falls in one period: what a merge may take from.
    struct CompactionKey {
        uint64_t    period_start{0};
        std::string symbol;
        std::string exchange;
        bool operator<(const CompactionKey& o) const {
            if (period_start != o.period_start) return period_start < o.period_start;
            if (symbol != o.symbol) return symbol < o.symbol;
            return exchange < o.exchange;
        }
    };
    struct CompactionPartition {
        /// When a seal last added a segment, which a partition must be quiet since to settle.
        std::chrono::steady_clock::time_point last_added{};
        /// When to look at it again: now after a change, its settling time after a look that found
        /// nothing to merge.
        std::chrono::steady_clock::time_point next_look{};
    };
    std::map<CompactionKey, CompactionPartition> compaction_partitions_;
    /// Where the last tick's looks stopped, so the next resumes after it.
    CompactionKey compaction_cursor_{};
    /// Written into a working directory, waiting for a sync before it is published.
    struct StagedMerge {
        std::vector<SegmentMeta> inputs;
        SegmentMeta output;
        uint64_t    synced_before{0};   ///< `syncs_started_` after the write: covered past it
    };
    std::vector<StagedMerge> staged_merges_;
    /// Published, their inputs waiting for a sync - which takes the rename to the device - and for
    /// every scan that copied them before the swap.
    struct RetiredInputs {
        std::vector<std::string>  dirs;
        std::weak_ptr<const void> readers;
        uint64_t                  synced_before{0};   ///< `syncs_started_` after the rename
    };
    std::vector<RetiredInputs> retired_inputs_;
    /// Segments a merge could not read whole, left as they are for the life of the process.
    std::unordered_set<std::string> unmergeable_;
    std::chrono::steady_clock::time_point last_merge_{};
    /// When a tick at the write ceiling last looked for a merge (compaction_step()).
    std::chrono::steady_clock::time_point last_heavy_look_{};
    /// When a merge's own sync last ran: under `none`, the only thing that puts a checkpoint on the
    /// device.
    std::chrono::steady_clock::time_point last_merge_sync_{};
    /// The last step's looks found a run waiting only for a checkpoint on the device.
    bool vouching_seen_{false};
    /// Under `none`, after a failed sync: merging stops until a restart, and nothing else does.
    bool merges_stopped_{false};
    /// Numbers the merges' working directories, so no two share one.
    uint64_t merge_seq_{0};
    std::chrono::steady_clock::time_point merge_backoff_until_{};
    LogEpisode merge_failures_{};
    /// Syncs of the data directory, numbered when they **start** - a seal's under a policy that
    /// syncs, the merges' own, and a seal's in the background (#190) - and the highest number of one
    /// that has finished and been taken in. What a step recorded when it wrote (`syncs_started_`,
    /// read after the write) is covered once `segment_syncs_` is past it: a sync that started after
    /// the write finished. Counted by start rather than by end since the background sync (#190): one
    /// that began before a merge wrote, and ended after, was taken for one that covered it. Not
    /// `none`'s, which sync nothing. `segment_syncs_` under flush_mtx_.
    std::atomic<uint64_t> syncs_started_{0};
    uint64_t segment_syncs_{0};
    /// The seal epoch the last checkpoint appended vouches for, and the one the last checkpoint known
    /// to be on the device does: a merge takes a segment of this WAL only at or below the second.
    /// Under `mtx_`, like the checkpoint's position.
    uint64_t checkpoint_seal_epoch_{0};
    uint64_t durable_seal_epoch_{0};
    /// Held snapshots' pins (`pin_segment_files()`); any thread. Shared with the handles, which a
    /// sender may release after this engine is gone.
    std::shared_ptr<std::atomic<int>> segment_file_pins_ = std::make_shared<std::atomic<int>>(0);


    std::unique_ptr<QueryEngine> query_engine_;

    // Replication (optional, disabled when port/primary_port == 0)
    ReplicationConfig                    repl_config_;
    ReplicationClientConfig              repl_client_config_;
    std::unique_ptr<ReplicationManager>  repl_mgr_;
    std::unique_ptr<ReplicationClient>   repl_client_;
    /// Whether a replication client of this engine is installing a snapshot (#254). Its own, so that
    /// `is_bootstrapping()` reads no pointer the failover thread replaces.
    std::atomic<bool>                    replica_bootstrapping_{false};

    // Failover (optional, disabled when coordinator endpoints are empty)
    FailoverConfig                       failover_config_;
    std::unique_ptr<FailoverManager>     failover_mgr_;
    std::atomic<NodeRole>                node_role_{NodeRole::STANDALONE};
    std::atomic<uint64_t>                current_epoch_{0};

    /// See `read_only()`. Set by the start's configuration and by every role transition.
    std::atomic<bool>                    read_only_{false};

    /// Client writes are refused (`OB_ERR_READ_ONLY`), decided under `mtx_` - the lock a write
    /// holds from its WAL append to its broadcast. Set by every demotion before it touches the
    /// stream, cleared only by a promotion (#204).
    ///
    /// `read_only_` cannot do this alone: the server reads it before it calls the engine, so a
    /// write that passed that check could still be appended - and answered OK - after a demotion
    /// had stopped the stream, or after a handover had announced where the stream ends. Measured:
    /// 4308 acknowledged writes a planned FAILOVER's target never received. Replicated records are
    /// not client writes and still apply.
    std::atomic<bool>                    writes_closed_{false};

    /// What both demotions do first, under `mtx_` (which the caller holds): close writes and say
    /// REPLICA everywhere a role is answered.
    void close_writes_locked();

    // TTL / data retention
    TTLConfig ttl_config_;
    std::atomic<uint64_t> ttl_segments_deleted_{0};
    std::atomic<uint64_t> ttl_bytes_reclaimed_{0};

    // Segments refused by merge_segments() because their directory was already in
    // the index. Should stay at zero: any increment means two flush paths raced and
    // the duplicate was caught by the index check rather than prevented by
    // flush_mtx_. Worth alerting on, and it is what the concurrency test asserts.
    std::atomic<uint64_t> segment_merge_refused_{0};
    /// When the last TTL sweep ran, for the sweep's **cadence** - on the monotonic clock, because
    /// "every five minutes" must not stretch or shrink when the wall clock is stepped. The sweep's
    /// **cutoff** is on the wall clock, because it is compared with event times (`ttl_cutoff_ns()`).
    /// Two clocks for two questions, and a `time_point` here rather than a count of nanoseconds, so
    /// the one cannot be compared with the other: a count from this clock read as a time is #163.
    /// Default-constructed until the first sweep, which runs at the first tick.
    std::chrono::steady_clock::time_point last_ttl_scan_{};

    // Sharding: symbols that have been migrated away from this shard
    std::unordered_set<std::string> migrated_symbols_;
    /// Symbols whose writes are refused while they move (#196, freeze_symbol()). Under mtx_.
    std::unordered_set<std::string> frozen_symbols_;
    /// Adoptions this node stores writes on (#196, begin_adoption()): symbol key -> the adoption's
    /// number, which a write taken on it carries. Numbered, so that a write taken on one abandoned
    /// is refused under an adoption of the same symbol begun since. Under mtx_.
    std::unordered_map<std::string, uint64_t> adoptions_;
    uint64_t last_adoption_{0};

    // Multi-master replication (optional, disabled when mm_config_.enabled == false)
    MultiMasterConfig                    mm_config_;

    /// Per-symbol sequence counters and per-origin high-water marks. Guarded by mtx_.
    SequenceTracker                      seq_tracker_;
    /// What the WAL's vector lacks since the one last written down (#189): the entries of
    /// `vector_cache_` whose frontier moved since, each once, and a flag per entry saying which are
    /// listed. Filled from the tracker's list of what moved, as the cache is. Guarded by mtx_.
    std::vector<std::size_t>             vector_unwritten_;
    std::vector<uint8_t>                 vector_unwritten_flag_;
    /// The next vector written down is whole: the first after a start, after the cache was rebuilt,
    /// after one that a rotation cut across, and the last before a clean stop that wrote changes
    /// (#189). Guarded by mtx_.
    bool                                 vector_whole_due_{true};
    /// The WAL file the last whole vector written down begins in: the changes after it stand on it,
    /// so retention keeps it (#189). kNoVectorBase when there is none. Guarded by mtx_.
    static constexpr uint32_t            kNoVectorBase = std::numeric_limits<uint32_t>::max();
    uint32_t                             vector_base_file_{kNoVectorBase};
    std::size_t                          vector_whole_bytes_{0};     ///< the last whole vector's size
    std::size_t                          vector_changes_bytes_{0};   ///< the changes' since
    /// The tracker's held_version() when the held set was last written down (#189). Guarded by mtx_.
    uint64_t                             held_version_written_{0};

    /// Snapshot of the vector for MM to read without touching mtx_. Its own small mutex,
    /// because the point is to be reachable from the MM io_loop under MM's lock.
    mutable std::mutex                   vector_cache_mtx_;
    std::vector<SequenceTracker::VectorEntry> vector_cache_;
    bool                                 vector_cache_truncated_{false};
    /// The tracker's `listings()` at the take the copy was last brought up to date from (#180
    /// part D). Under `vector_cache_mtx_`, with the copy.
    uint64_t                             vector_cache_covers_{0};

    /// Rebuild the snapshot above from the tracker, whole. Caller must hold mtx_.
    void refresh_version_vector_cache();
    /// Bring it up to date with the frontiers that moved since the last update or rebuild (#180):
    /// the flush tick calls it whether or not it seals, so what peers are told is at most one tick
    /// old - at the cost of what moved, not of the vector, which is the difference between a few
    /// microseconds a tick and 286 us at 4 000 entries. Caller holds mtx_, on the flush thread -
    /// never from under the mesh manager's lock, which is what the cache is for.
    void update_version_vector_cache();
    /// Where each (symbol, origin) sits in `vector_cache_`, so an update finds it. Guarded by mtx_
    /// (only the flush thread and the rebuilds, all under it, touch it); `vector_cache_` itself is
    /// also written under `vector_cache_mtx_`, which the mesh manager reads it under.
    std::unordered_map<std::string, std::unordered_map<uint16_t, std::size_t>> vector_cache_index_;
    std::unique_ptr<HybridLogicalClock>  hlc_;
    std::unique_ptr<MultiMasterManager>  mm_mgr_;

    // Background flush thread
    std::thread       flush_thread_;
    std::atomic<bool> stop_flush_{false};
    std::mutex        mtx_;

    // Serialises every path that writes segments or mutates stores_.
    //
    // Separate from mtx_ on purpose: segment I/O must not block writers, so Phase B
    // deliberately runs outside mtx_. But two flushers in Phase B at once each saw
    // the same active segment, wrote the same directory and merged the same meta,
    // so every row in it came back from SELECT twice. A concurrent stores_.clear()
    // during a role transition freed stores mid-iteration on top of that.
    //
    // LOCK ORDER: flush_mtx_ → mtx_ → ColumnarStore::index_mtx_. Never the reverse.
    std::mutex        flush_mtx_;

    // Shutdown signalling for the flush thread. Kept separate from pending_cv_
    // so that backpressure traffic cannot interfere with it, and so that close()
    // does not have to wait out a full flush interval before join() returns.
    std::mutex              flush_stop_mtx_;
    std::condition_variable flush_stop_cv_;

    /// What the checkpoint of a background seal sync claims (#190), frozen when the sync is asked for.
    struct SealSyncClaim {
        WalPosition position{};          ///< claim_locked() when the sync was asked for
        uint64_t    seal_epoch{0};       ///< seal_epoch_ then
        bool        blocks_waiting{false};   ///< the checkpoint's form: with the epoch, or eight bytes
    };
    /// The background seal sync (#190, seal_sync_loop()): what was asked for and not started, whether
    /// one runs, the claim of the last that finished and was not taken in yet, the first failure not
    /// taken in, and that sync's start number. Under seal_sync_mtx_.
    std::thread                  seal_sync_thread_;
    std::mutex                   seal_sync_mtx_;
    std::condition_variable      seal_sync_cv_;
    std::optional<SealSyncClaim> seal_sync_asked_;
    bool                         seal_sync_running_{false};
    std::optional<SealSyncClaim> seal_sync_done_;
    int                          seal_sync_errno_{0};
    uint64_t                     seal_sync_done_stamp_{0};
    double                       seal_sync_ms_{0};
    bool                         seal_sync_stop_{false};
    bool                         seal_sync_alive_{false};   ///< the loop runs
    uint64_t                     seal_sync_hold_from_{UINT64_MAX};   ///< see hold_seal_syncs_from_for_test()
    uint64_t                     seal_syncs_finished_{0};

    /// The WAL files retention lets go are removed on a thread of their own (#277, wal_removal_loop()).
    /// The unlink of a 512 MB file took the flush thread 34-37 ms on ext4 and 16-17 ms on XFS, twice in
    /// a round of #190's ingest, while the writers filled the other half of the pending queue in 32-36 ms:
    /// most of the steady state's writes that waited at the ceiling waited during one. A tick still
    /// decides what may go, under mtx_, and asks; the thread removes every file below the highest index
    /// asked for. Under wal_removal_mtx_: what was asked, what was done, whether a removal runs.
    std::thread             wal_removal_thread_;
    std::mutex              wal_removal_mtx_;
    std::condition_variable wal_removal_cv_;
    uint32_t                wal_removal_asked_{0};
    uint32_t                wal_removal_done_{0};
    bool                    wal_removal_running_{false};
    bool                    wal_removal_stop_{false};
    bool                    wal_removal_alive_{false};   ///< the loop runs
    /// Held through every removal of WAL files - this thread's, and a new lineage's own in
    /// begin_wal_lineage_locked() - so that two never walk the directory at once; and by a test.
    std::mutex              wal_removing_mtx_;

    /// Set by a writer that has run out of room, cleared by the flush loop when it wakes.
    ///
    /// Without it a writer at the ceiling waits for `--flush-interval-ms` to elapse, because
    /// nothing asks the flush loop to run on account of a writer waiting — and the work it is
    /// waiting for takes **73 ms** for a full million rows, measured on an m9g.xlarge under a
    /// load average of 2.95, linear at 0.068 µs a row. At a one-second interval that is a
    /// thirteenfold wait for the same work (#137).
    ///
    /// **Lock order.** `request_flush()` takes `flush_stop_mtx_` while the caller holds `mtx_`,
    /// which adds `mtx_ → flush_stop_mtx_` to the order documented above - and the mesh manager's
    /// `request_vector_refresh()` from under its own lock, which adds that one's too (#180 part D).
    /// It is safe because `flush_stop_mtx_` is a leaf: besides these wakes it is taken in exactly
    /// two places — the wait in `flush_loop()` and the wake in `close()` — and nothing is taken while
    /// it is held.
    /// Taking it is not optional: setting the flag without it loses the wake-up when the flush
    /// loop has evaluated its predicate and not yet slept.
    std::atomic<bool> flush_now_{false};

    /// Loud once when writers start waiting, loud once when they stop (#116's mechanism).
    /// Guarded by `mtx_`, which every waiter already holds.
    LogEpisode backpressure_;

    /// How long a writer waits for room before the write is refused.
    ///
    /// Asking for a flush removes the dependency on the operator's interval; it does not help
    /// when the flush itself cannot make progress, which is a full disk or #113's `EIO`. Sixty
    /// times the 73 ms a full ceiling takes to flush, so a healthy flush never reaches it even on
    /// a machine an order of magnitude slower — a deadline a healthy write can touch is a gate on
    /// a clock, and those teach operators to ignore refusals.
    ///
    /// **What it bounds, exactly.** `wait_for` times the *condition* wait and not the
    /// reacquisition of `mtx_` afterwards, and the flush holds `mtx_` for the whole of its first
    /// phase — measured at **1.2 s** for a million rows on the development machine, against
    /// 73 ms for the segment write that follows it outside the lock. So a writer parked behind
    /// that phase is not bounded by this deadline and will not be refused: it waits for the
    /// mutex, gets it, finds room, and proceeds. That is the right outcome and it is not what
    /// the constant's name suggests, which is why it is written here. A mutation shortening this
    /// to one millisecond therefore **survives** the unit tests, and the case it does bite —
    /// a flush that throws, releases `mtx_` and leaves the queue full — is the fault-injector
    /// test this item has not written yet.
    static constexpr std::chrono::seconds kBackpressureDeadline{5};

    /// Ask the flush loop to run now. Caller may hold `mtx_`; see `flush_now_`.
    void request_flush();

    /// Wait for room in the pending queue. False means the deadline passed and the caller must
    /// refuse the write rather than accept one it cannot store.
    [[nodiscard]] bool await_pending_room(std::unique_lock<std::mutex>& lock);

    // Pending rows for columnar flush
    struct PendingRow {
        /// Its delta's symbol and exchange (#270). Two strings until then, built again for every
        /// level of every write on the client loop; the name is made once per pair and stays put.
        const RowName* name;
        SnapshotRow row;
        /// Whether this node wrote it (#184): a segment records its own rows' highest number, which
        /// a restart continues this node's counter from - every origin's highest, which is all a row
        /// could say, put holes in the stream a peer's frontier cannot pass.
        bool own;
    };
    // 64 bytes where it was 120, and nothing to construct or destroy: a chunk is cleared without a
    // walk over its rows (#270).
    static_assert(sizeof(PendingRow) == 64, "a pending row is a name, a row and a flag");
    static_assert(std::is_trivially_copyable_v<PendingRow> && std::is_trivially_destructible_v<PendingRow>,
                  "a pending row owns nothing");

    /// Queue the row of one level for the columnar flush, written in its slot (#270). Caller holds
    /// `mtx_`. `level_index` is the level's index in its update, as every row has always said.
    ///
    /// The row that brings the queue to half its ceiling asks for the flush (#276). The queue fills
    /// at the write rate and empties a tick at a time, and until then only a writer that found no
    /// room asked for a tick: under #190's ingest, 10.6-13.7 M levels a second against the default
    /// 100 ms interval, the writers reached the ceiling before the interval did, 40-48 times in a
    /// round of about 3 s, and each waited for a tick to take the queue, sync its WAL and drain it.
    /// Asked for at half, the tick runs while the writers fill the other half, as often as the rate
    /// needs. Between two takes of the queue one row reaches half, so one request is made: not again
    /// by every writer between the request and the take, and not on account of the rows a tick holds
    /// while it syncs and drains them, which count against the ceiling but are not in the queue -
    /// either would follow each tick with another, for whatever came in while it ran. Rows put back
    /// by a failed sync return all at once, not a row at a time: a flush that fails with half the
    /// ceiling queued is retried by the interval or the ceiling, as before, not by every write.
    void queue_row(const RowName& name, const DeltaUpdate& delta, uint16_t level_index,
                   const Level& level, bool own) {
        PendingRow& pr = pending_rows_.emplace_back();
        pr.name = &name;
        pr.own = own;
        SnapshotRow& row = pr.row;
        row.timestamp_ns    = delta.timestamp_ns;
        row.sequence_number = delta.sequence_number;
        row.side            = delta.side;
        row.level_index     = level_index;
        row.price           = level.price;
        row.quantity        = level.qty;
        row.order_count     = level.cnt;
        if (pending_rows_.size() == MAX_PENDING_ROWS / 2) [[unlikely]] request_flush();
    }
    /// A queue of fixed-size chunks rather than a vector (stage 5 of #151): a flush tick takes
    /// every row queued so far in one short hold of mtx_, drains them without it, and gives each
    /// chunk back as it is done. `chunked_queue.hpp` says what two swapped vectors did to memory
    /// instead. The chunks it keeps are bounded by the ceiling's worth of rows, plus two.
    using PendingQueue = ChunkedQueue<PendingRow>;
    PendingQueue pending_rows_{MAX_PENDING_ROWS / PendingQueue::chunk_rows() + 2};

    /// How far into the WAL the last completed drain reached: the position it stamped into its
    /// stores. **The engine's answer to "how much of the log is in segment files"** once a flush's
    /// segments are written (#159) - which survives a killed process and not a power cut, so since
    /// #160 its reader is `durable_up_to_`, which takes this value once a sync has covered those
    /// files. Both used to read the log's end instead, later by whatever writers appended while
    /// the flush wrote segments without `mtx_`. Written and read under `mtx_`, with `flush_mtx_`
    /// held from the drain to the checkpoint, so no other drain comes between them. Zero until a
    /// first drain, which reads as covering nothing - the direction in which a reader may be wrong.
    WalPosition drained_up_to_{};

    /// How far the WAL is durable in segments **on the device** (#160): the drain position of the
    /// last flush whose segments a successful `syncfs()` covered. This, not `drained_up_to_`, is
    /// what the checkpoint claims and what WAL retention reads - `drained_up_to_` says the rows are
    /// in segment files, which survives a killed process and not a power cut: measured, a cut after
    /// a flush brought back eight empty segment files under a checkpoint that claimed them. Equal to
    /// `drained_up_to_` after a flush that synced; it stops at the first failed sync of any kind, for
    /// the rest of the process (`checkpoints_frozen_`). Under `--fsync-policy none` it follows
    /// `drained_up_to_` without a sync. Written and read under `mtx_`, like `drained_up_to_`.
    WalPosition durable_up_to_{};

    /// What the newest checkpoint **known to be on the device** claims (#160) - the one WAL
    /// retention reads. A checkpoint is appended without a sync of its own, and the next WAL sync
    /// (the next tick's, or the next write's under `every`) is what makes it durable. Retention in
    /// the same tick that appended it would otherwise delete WAL files on the strength of a record
    /// a power cut could still take, while the unlink survives: the segments that checkpoint
    /// vouched for would then be rebuilt at startup from records that are gone. So this takes
    /// `durable_up_to_` once a WAL sync has covered the checkpoint - one tick later, which is what
    /// retention pays - and never after a failed one (`checkpoints_frozen_`). Under
    /// `--fsync-policy none` it follows `durable_up_to_` at once. Under `mtx_`.
    WalPosition retention_floor_{};

    /// The data directory, open for `syncfs()` from `open()` to `close()` (#160). -1 until then.
    int data_dir_fd_{-1};

    /// Set by the first failed sync of any kind - a flush's `syncfs()` or a WAL `fsync` - and never
    /// cleared in this process (#160). Linux reports a failed sync once and marks the pages it could
    /// not write clean, so the next sync succeeds without writing them: a checkpoint after it would
    /// vouch for segments, or for a checkpoint, the device may not have. So from the first failure
    /// no checkpoint is appended and the retention floor stays where it was; the restart, which
    /// replays from the last checkpoint synced before the failure, is what rebuilds the segments
    /// written since, and the WAL still holds every record they need. Under `mtx_`.
    bool checkpoints_frozen_{false};

    /// Rows a flush tick has taken out of `pending_rows_` and not yet drained into their stores
    /// (stage 5 of #151). The tick takes them under mtx_, syncs their WAL records and drains them
    /// **without** it, and lowers this chunk by chunk as each is drained - so a writer waiting at
    /// the ceiling waits for one chunk, not for the tick. Zero outside a tick: the tick holds
    /// `flush_mtx_` from taking the rows to giving the last chunk back, so nothing else that drains
    /// or replaces the queue runs in between.
    ///
    /// Atomic, and lowered **without** mtx_: the first version took mtx_ for each chunk, and at four
    /// pipelining connections on the m9g.xlarge the drain, queueing ~250 times a tick behind every
    /// writer, fell behind them - 10.6 -> 9.0 M levels/s - and under `--fsync-policy every`, where a
    /// writer holds mtx_ through its fsync, it could not give chunks back as fast as they filled.
    /// Set, and zeroed on a failure, under mtx_; read under it by everything that counts the queue.
    ///
    /// Everything that counts the queue counts these as well (`queued_rows()`): they are not in a
    /// segment yet, a reader of `STATUS` or `holds_no_data()` must not see them vanish for the
    /// length of an `fsync`, and the room a writer waits for is room in both - otherwise a tick
    /// that starts at the ceiling would let the queue grow to twice it while the sync runs.
    std::atomic<size_t> detached_rows_{0};

    /// Rows not yet in a segment: the queue, plus what a flush tick has taken. Caller holds mtx_.
    size_t queued_rows() const {
        return pending_rows_.size() + detached_rows_.load(std::memory_order_relaxed);
    }

    // Backpressure: maximum number of pending rows before apply_delta blocks.
    // A million rows of 64 bytes - 64 MB, in chunks of 256 KiB - plus the names they point at, one per
    // pair. 120 MB before #270, whose rows carried two strings. Prevents OOM under sustained ingestion.
    static constexpr size_t MAX_PENDING_ROWS = 1'000'000;
    std::condition_variable pending_cv_;  // signalled when pending_rows_ is drained

    // Helpers
    /// Buffer for a symbol whose "SYMBOL.EXCHANGE" key the caller already built.
    ///
    /// The write path has that key in hand — it needs it for the migrated-symbol check and for the
    /// sequence tracker — and the two-argument overload below rebuilt it from scratch: two
    /// std::string temporaries from the char arrays plus the concatenation, three allocations per
    /// write on the hottest path in the engine (roadmap #66).
    SoABuffer&     get_or_create_buffer(const std::string& key, const char* symbol,
                                        const char* exchange);

    /// The same book with the name of the pair that made it (#270), for a write that queues rows.
    LiveBook&      get_or_create_book(const std::string& key, const char* symbol, const char* exchange);

    /// Convenience for callers that do not have the key yet.
    SoABuffer&     get_or_create_buffer(const std::string& symbol, const std::string& exchange);

    /// Stamp `delta` with a sequence number and record a GAP if its origin's stream skipped.
    ///
    /// Called under mtx_ immediately before the WAL append, so the numbers a symbol receives
    /// are in WAL order. A delta arriving with a non-zero number keeps it: that number was
    /// minted by whoever originated the record, and renumbering it here would make catch-up
    /// compare numbers from different nodes.
    void stamp_sequence(DeltaUpdate& delta, uint16_t origin, const std::string& key);

    /// `stamp_sequence()` without the GAP record: the number is assigned, a gap is counted and
    /// logged, and whether there was one is returned, for a caller that writes the GAP itself - a
    /// batch, which puts it into the WAL directly in front of its DELTA (`WalDelta::gap_before`),
    /// the place `stamp_sequence()` puts it. Caller holds `mtx_`.
    [[nodiscard]] bool observe_sequence(DeltaUpdate& delta, uint16_t origin,
                                        const std::string& key);

    /// Cap on what gets written down, and on the copy peers are told: the memory bound a vector in
    /// parts has (#177). It was 4 096, and the single-record format stopped at 1 560 below it - so a
    /// node of a few thousand instruments wrote "send everything" down, restarted with no vector, and
    /// exported nothing, which the mesh read as "the peer lacks nothing".
    static constexpr std::size_t kMaxPersistedVectorEntries = VV_MAX_ENTRIES;
    /// The generation of the vector in parts last written down (#177); a restart puts parts back
    /// together by their order, and this says which parts belong together. Guarded by `mtx_`.
    uint32_t vector_generation_written_{0};
    std::atomic<bool> skip_vector_persistence_{false};   ///< see skip_vector_persistence_for_test()
    std::function<void()> while_sealing_for_test_;       ///< see while_sealing_for_test()
    std::function<void()> while_syncing_wal_for_test_;   ///< see while_syncing_wal_for_test()
    std::function<void()> between_snapshot_cut_and_walk_for_test_;   ///< see between_snapshot_cut_and_walk_for_test()
    /// Held ranges written down per persist. The WAL payload length is 16-bit, so this is a hard
    /// ceiling rather than a preference: 3000 ranges is ~48 KB of payload plus entry headers.
    static constexpr std::size_t kMaxPersistedHeldRanges = 3000;

    /// Read size when checksumming snapshot files. One buffer, reused for every file, rather
    /// than an allocation the size of each file — which for a large segment meant a large
    /// transient allocation on whichever thread asked for the snapshot (#79).
    static constexpr std::size_t kSnapshotReadChunk = 256u * 1024u;

    /// Write the version vector to the WAL if any frontier moved since it was last written.
    /// **Caller must hold mtx_** — it is called from inside the flush's merge block.
    void persist_version_vector_if_changed();

    /// Close a mesh node's numbering from before per-origin numbers, once (#187): every origin of
    /// every symbol the tracker holds is declared up to kClosedNumberingBase - 1 and this node's own
    /// numbers go on from the base; the vector goes into the WAL and onto the device, then the data
    /// directory notes it (`numbering_closed`), and a start that finds the note does nothing.
    /// `legacy_segments` is how many segments from before #184 the store holds. Takes `mtx_`.
    void close_legacy_numbering(size_t legacy_segments);

    /// After a snapshot's vector is adopted: note that the numbering is closed when the sender's
    /// was - its vector states frontiers at the base - and remove the note when it was not (#187).
    /// Caller holds `mtx_`.
    void note_numbering_of_installed_snapshot(
        const std::vector<SequenceTracker::VectorEntry>& vector);

    /// Whether a record already seen for this (symbol, origin) is applied again or dropped.
    /// Named rather than a bool at the call site: `apply_delta_impl(delta, levels, true)` says
    /// nothing about which way true goes.
    enum class DuplicatePolicy { Apply, DropIfSeen };

    /// `apply_delta()`, `apply_delta_replicated()` and `apply_delta_mm()`: `apply_local_writes()`
    /// with one write, and what it could not apply thrown with the text it always had. One
    /// acquisition of `mtx_` either way: a wrapper that checked `has_seen()`, released the lock and
    /// delegated would leave a window between the check and the append.
    ob_status_t apply_delta_impl(const DeltaUpdate& delta_in, const Level* levels,
                                 DuplicatePolicy policy, bool multi_master,
                                 bool replace_side = false);

    /// The one local write path: `apply_delta()`, `apply_delta_replicated()`, `apply_delta_mm()`
    /// and both batch entry points are this, with one write or with several. One acquisition of
    /// `mtx_` for the whole batch; see `apply_deltas()` for what that changes and what it keeps.
    void apply_local_writes(std::span<const ClientWrite> writes, std::span<WriteOutcome> outcomes,
                            DuplicatePolicy policy, bool multi_master);

    /// Hand a record the WAL has just written to the replicas, with the position the append
    /// returned (#98). Caller holds `mtx_` and calls this in WAL order: the replicas apply in the
    /// order they are sent.
    void broadcast_to_replicas(const DeltaUpdate& delta, const Level* levels, WalPosition at);

    /// The in-memory half of a write the WAL holds: the live book, the rows for the columnar
    /// flush, and the subscribers. Caller holds `mtx_`. Returns the book's status.
    ob_status_t apply_in_memory(const std::string& key, const DeltaUpdate& delta,
                                const Level* levels);

    /// Multi-master: note each level's HLC with the conflict resolver. Caller holds `mtx_`.
    void note_local_hlcs(const DeltaUpdate& delta, const Level* levels, const HLCTimestamp& hlc);

    /// Multi-master: send a local write to the peers. Caller must **not** hold `mtx_` (#80).
    void broadcast_to_peers(const DeltaUpdate& delta, const Level* levels,
                            const HLCTimestamp& hlc);

    /// Path of the file holding the replication position, or empty when nothing saves one.
    ///
    /// Read from `repl_client_config_.state_file` rather than rebuilt from `base_dir_`. The
    /// rebuilt form happened to be right in production, where `tcp_server.cpp` sets the config to
    /// `<data_dir>/repl_state.txt` — and silently deleted nothing anywhere the path is configured
    /// differently, which every unit test does.
    std::string replication_state_path() const;

    /// Forget where we were in a primary's stream, because this node's data is no longer a prefix
    /// of it.
    ///
    /// Called from `promote_to_primary()` and **not** from `demote_to_replica()`, which is the
    /// inversion #101 is about: the position used to be deleted on the way *into* replication,
    /// which is exactly when it is needed. The moment that matters is the one where this node
    /// starts writing records of its own.
    void discard_saved_replication_position();

    /// Identity of this data directory's WAL, so a position recorded in a segment can be told
    /// apart from one that arrived with a snapshot. Read from `<base_dir>/wal_identity`, generated
    /// on first open. Deliberately outside every segment directory: a snapshot ships segment
    /// directories, and an identity that travelled with them would defeat its own purpose.
    void load_or_create_wal_identity();

    /// Begin a new WAL lineage (#197): a new identity, durably, and a first file after this moment,
    /// the files before it removed. For a store that now holds rows no record of this WAL holds - a
    /// snapshot installed, the store discarded to replay from zero - so a replica asking this node,
    /// a primary later, for the log from the start is told WAL_TRUNCATED and sent a snapshot, and a
    /// restart replays none of the records of the store that was replaced. Caller holds `flush_mtx_`
    /// and `mtx_`. Throws, having changed nothing, when the identity cannot be written.
    void begin_wal_lineage_locked(const char* why);
    /// Atomic since #197: a snapshot install begins a new lineage, and the accessor reads it without
    /// a lock. Written only under `flush_mtx_` and `mtx_` after `open()`.
    std::atomic<uint64_t> wal_identity_{0};

    /// The WAL archive (#34): its directory, empty for none, and the seconds after which a WAL file
    /// holding a record is rotated so that the archive gets it. Set before `open()`.
    std::string wal_archive_dir_;
    uint32_t    wal_archive_interval_s_{60};
    /// Made at the first `open()` with an archive, its thread run from `open()` to `close()`. The
    /// flush tick's retention keeps every WAL file from `archived_before()` on.
    std::unique_ptr<WalArchiver> wal_archiver_;
    /// The scan pool (#246, stage 2): its size, set before `open()`, and the pool from `open()` to
    /// `close()` - the query engine holds a pointer to it for that long, and no longer.
    unsigned scan_threads_{0};
    const LoopLoad* loop_load_{nullptr};
    unsigned loop_load_cpus_{0};
    std::unique_ptr<ScanPool> scan_pool_;
    /// The file the flush tick last saw the writer in, and when it first saw a record in it: the
    /// clock of the rotation for the archive. Flush thread, under `mtx_`.
    uint32_t archive_seen_file_{std::numeric_limits<uint32_t>::max()};
    std::chrono::steady_clock::time_point archive_record_seen_at_{};
    /// Rotate the WAL when its file has held a record for the archive's interval (#34, 1.3), and
    /// wake the archiver whenever a file was closed since the last tick. Caller holds `mtx_`.
    void rotate_for_the_archive_locked();
    /// `ob_wal_archive_pending_files` and `ob_wal_archive_oldest_pending_seconds`, from the flush
    /// tick (#34). Without `mtx_`: it reads two atomics and stats one file.
    void publish_wal_archive_gauges();

    /// What a start takes from the whole WAL besides its last checkpoint, gathered in the pass that
    /// finds it (#174). The vector, the held numbers and the epoch were a pass each, and a pass over
    /// a WAL of 422 MB took 4.9 s before it was read in blocks; each is still the last of its kind.
    struct WalStartRecords {
        /// The last whole vector with the changes written after it (#177, #189).
        VectorFromWal vector;
        /// The payload of the last HELD_SEQUENCES record: empty when there is none.
        std::vector<uint8_t> held;

        void note(const WALReplayContext& ctx);
    };

    /// True when a usable vector was restored - which a segment received from a peer relies on
    /// to leave this node's counter where the vector puts it (#184).
    bool restore_version_vector(WalStartRecords& from_wal);

    /// Restore the numbers held above the frontiers from the last HELD_SEQUENCES record.
    ///
    /// Separate from the vector restore, and called even when there is no usable vector: held
    /// numbers are independently useful, and importing them can only raise what this node claims
    /// to have seen.
    void restore_held_sequences(const WalStartRecords& from_wal);
    /// The store for `symbol.exchange`, created if it is new. Caller holds `flush_mtx_`, which every
    /// mutator of `stores_` holds, so a lookup needs nothing more; a creation - the one insertion
    /// into `stores_` - also takes mtx_ unless `mtx_held`, because `holds_no_data()` reads the map
    /// under mtx_ alone.
    ColumnarStore& get_or_create_store(const std::string& symbol, const std::string& exchange,
                                       bool mtx_held);
    void flush_loop();

    /// One flush: drain, segment I/O, gauge, WAL truncation and the TTL scan.
    ///
    /// Separated from the loop so the loop can put an exception boundary **around one tick** and
    /// run the next one. Without that, the first `ENOSPC` from the WAL ends the flush thread for
    /// the life of the process - which stops the node dying (#112) and leaves it never flushing
    /// again, a guarantee absent in production rather than a crash. The tick contains no
    /// `continue`, `break` or `return`, which is what made moving it out of the loop mechanical.
    void flush_tick();

    /// Failed `fsync` counts already published, so the counter is fed a delta rather than a total.
    ///
    /// The registry's counter API takes an increment, and `WALWriter` keeps a running total - so
    /// publishing the total each tick would count every past failure again. The writer owns the
    /// number because the failure happens there; the engine owns the publishing because the writer
    /// has no registry (#113).
    uint64_t published_fsync_failures_{0};

    /// WAL records already published, and replayed records already published.
    ///
    /// Two more of the shape above, and the second one is why they all go through
    /// `publish_counter_delta()` rather than three copies of a subtraction: `repl_client_` is
    /// **rebuilt on every role change** (`demote_to_replica()` constructs a new one), so its total
    /// restarts at zero while the registry's counter must not. A bare `total - published` freezes
    /// the metric from that moment until the new client passes the old total — which is precisely
    /// the window an operator is watching, a node that has just become a replica and is catching
    /// up. `WALWriter` and `HybridLogicalClock` live as long as the engine, so the naive form
    /// happens to be correct for them; that is a property of those two objects and not of the
    /// pattern (#117).
    uint64_t published_wal_records_{0};
    uint64_t published_repl_replayed_{0};

    /// Feed `name` the difference between a counter owned elsewhere and what has been published,
    /// tolerating the source restarting from zero.
    void publish_counter_delta(const char* name, uint64_t total, uint64_t& published);

    /// HLC drift excursions already published, for the same reason and by the same shape as the
    /// field above: the clock keeps a running total and the registry's counters take an increment.
    /// The clock owns the number because the excursion is observed there, and it has no registry
    /// to publish to — `liborderbook_hlc` links nothing, deliberately (#120).
    uint64_t published_drift_excursions_{0};

    /// The decoded columns' hits, misses and evictions already published (#220), by the same shape:
    /// the store keeps the totals, and a new budget starts them again from zero.
    uint64_t published_decoded_hits_{0};
    uint64_t published_decoded_misses_{0};
    uint64_t published_decoded_evictions_{0};
    uint64_t published_decoded_chunks_passed_{0};   ///< #288
    uint64_t published_decoded_arena_fallbacks_{0};
    /// The decoded columns' counters and gauges, from the store's totals; after every flush tick.
    void publish_decoded_columns();

    /// Consecutive failed ticks, so the log reports an episode rather than one line per interval.
    ///
    /// A permanently full disk would otherwise write an ERROR every flush interval for ever -
    /// #95's shape, where a reconnect failure logged at loop frequency until the process died.
    uint64_t consecutive_flush_failures_{0};

    /// Apply a DELTA record read back from the WAL during open().
    ///
    /// Does two things from apply_delta(): the SoA update and the pending-row enqueue.
    /// Deliberately not: writing to the WAL (the record is already there, and writing
    /// it again would grow the log on every restart), broadcasting to replicas or
    /// peers (each node replays its own WAL, so re-sending duplicates on the other
    /// side), notifying subscribers (nothing is subscribed before open() returns), or
    /// waiting on backpressure (nobody is competing for the buffer yet).
    void apply_delta_replayed(const DeltaUpdate& delta, const Level* levels, bool own);

    /// Replay the WAL tail into memory. Returns records applied.
    ///
    /// Requires combined_store_.open_existing() to have run, and the segments no surviving
    /// checkpoint vouches for to have been removed (#160): a record a remaining segment already
    /// holds is skipped by the WAL position that segment recorded (#63), which needs the index.
    /// The live book of every symbol in the store, rebuilt from history by price (#235): the book a
    /// `WHERE AT` of the last instant answers. A start replayed the WAL's tail into the live book and
    /// nothing else, so after a clean stop `BOOK` refused every symbol, and after a crash held only
    /// what came after the last checkpoint. Called by `open()` once the recovered records are
    /// history and before anything serves or writes.
    void restore_live_books();
    /// The same, with `mtx_` held: after a snapshot is installed or a store found on disk adopted,
    /// whose live books were cleared with the rest of the state they described.
    void restore_live_books_locked();

    /// Rows sealed since a symbol's last summary, and the prices that summary held.
    struct SummaryProgress {
        uint64_t rows{0};
        size_t prices{0};
    };
    std::unordered_map<std::string, SummaryProgress> summary_progress_;
    uint64_t book_summary_rows_{kDefaultBookSummaryRows};

    uint64_t replay_wal_tail(WALReplayer& replayer, const WALReplayer::LastCheckpoint& last);
    void flush_drain_pending();

    /// The rows waiting, and a sync of the WAL records they came from, with the engine's lock held
    /// only to take them (#151's ticket, #190): under `mtx_` the WAL's sync ticket, the rows, and
    /// `under_the_lock` in the same hold; the `fsync` without the lock; the ticket settled under it
    /// again. A failed sync puts the rows back at the front of the queue and throws `failure`. The
    /// ticket's position goes to `covered`: every row taken has its record before it, the sync
    /// covered it, and it is what the drain stamps into the blocks. `what` names the two holds in
    /// the slow-lock log (`TimedLock`). Caller holds `flush_mtx_`, so no other drain comes between.
    PendingQueue::Batch take_pending_synced(const char* what, const char* failure,
                                            WalPosition& covered,
                                            const std::function<void()>& under_the_lock = nullptr);    // Phase A: drain pending_rows_ → per-symbol append (must hold mtx_)
    /// The drain itself: `batch` into its per-symbol stores, each store stamped with `covered` -
    /// the WAL position every one of these rows' records is at or before, and which a sync has
    /// reached - and `drained_up_to_` set to it once every row is in. Each chunk is given back to
    /// `pending_rows_` as soon as it is drained, lowering `detached_rows_`, which the caller set
    /// to the batch's rows - neither under mtx_. With `mtx_held` the caller holds mtx_ throughout;
    /// without it, the caller holds only `flush_mtx_`, and mtx_ is taken just to create a store and
    /// at the end (stage 5 of #151). On a throw - a segment write the disk refused (#161) - the rows
    /// it appended stay in their stores and the rest go back in front of the queue, and no drain
    /// position is recorded.
    void drain_batch(PendingQueue::Batch& batch, WalPosition covered, bool mtx_held);
    /// Phase B: segment I/O, the segment sync, and the index merge (hold `flush_mtx_`, not `mtx_`).
    /// Returns 0, or the `errno` the segment sync failed with - in which case the segments are
    /// merged and visible, and no checkpoint claims them or anything after them in this process
    /// (#160). The flush tick counts and goes on; `FLUSH` answers `ERR`, because a client that
    /// asked is told.
    ///
    /// `drained_rows` is what the tick drained (`pick_seals()`), and `kNoRowLimit` for the rest.
    ///
    /// `claim_regardless` appends the checkpoint even when nothing was left to seal, after a sync of
    /// its own: what drop_symbol() needs, because the last checkpoint can be older than a seal that
    /// claims nothing (seal_symbol()), and a restart replays from it.
    ///
    /// `credit` is the flush tick's for seals by age, which this spends; null for the rest.
    int flush_write_and_merge(bool seal_all, size_t drained_rows, bool claim_regardless = false,
                              bool sync_in_background = false, AgeSealCredit* credit = nullptr);

    // ── The seal's sync in the background (#190) ──────────────────────────────
    //
    // A tick used to wait for the syncfs() of what it sealed before it could drain the queue again -
    // 1.2 - 2.7 s at the median at the write ceiling, 9.6 s at worst, on a device slower than the
    // ingest, while the queue lasts 0.55 s there. The tick hands the sync to seal_sync_loop() now,
    // with the claim frozen when it asks, and the next tick appends the checkpoint once the sync is
    // done - under flush_mtx_ and before its own WAL sync, where the checkpoint always was.
    /// Hand the sync of what the tick just sealed to the background, with its claim; one asked for
    /// while another runs replaces any not started, whose claim it covers. Holds flush_mtx_.
    void ask_seal_sync(const SealSyncClaim& claim);
    /// Take in what a background sync came to - once it finished, or, with `wait`, once none runs or
    /// is asked for: a failure freezes the checkpoints; a success appends the checkpoint it was asked
    /// for, the vector before it. Holds flush_mtx_, not mtx_.
    void receive_seal_sync(bool wait);
    void seal_sync_loop();
    void stop_seal_sync();

    /// Ask for the WAL files below `before_index` to be removed off the flush thread (#277); an index
    /// no higher than one asked for already asks for nothing. Without the thread - before open(), after
    /// close() - they are removed here.
    void ask_wal_removal(uint32_t before_index);
    void wal_removal_loop();
    /// Stop the thread once every removal asked for is done.
    void stop_wal_removal();

    /// flush_incremental(), and with `claim_regardless` a checkpoint whatever it sealed.
    void flush_everything(bool claim_regardless);

    /// holds_symbol() for a caller that holds mtx_.
    bool holds_symbol_locked(const std::string& symbol_key) const;

    /// One store's seal: its first `count` blocks written into `metas` (#165 part 2a).
    struct Seal {
        ColumnarStore* store{nullptr};
        size_t count{0};
        size_t rows{0};
        std::vector<SegmentMeta> metas;
        /// The blocks the seal wrote its segment from, kept for write_book_summaries() when the seal makes a
        /// summary due (#286): their rows are the segment's, and the summary is composed from them rather
        /// than by reading the segment back. Empty otherwise.
        std::vector<std::shared_ptr<const RowBlock>> sealed;
    };
    /// Which stores to seal, oldest first: every store with blocks, `only`'s, or what is due within
    /// the share of a tick that drained `drained_rows` and the seals by age `credit` allows, which it
    /// then spends (`pick_seals()`). Holds `flush_mtx_`.
    std::vector<Seal> choose_seals(bool seal_all, ColumnarStore* only, size_t drained_rows,
                                   AgeSealCredit* credit = nullptr);
    /// Write each seal's segments from its blocks. A store whose write fails keeps its blocks and is
    /// dropped from `seals`, with what it wrote removed. Returns the first failure, or null. Holds
    /// `flush_mtx_`; `mtx_` or not. `with_summaries`: the caller writes the summaries the seals make due
    /// (write_book_summaries()), and a seal that makes one due keeps its blocks for it (#286).
    std::exception_ptr write_seals(std::vector<Seal>& seals, bool with_summaries = false);
    /// Replace the sealed blocks with their segments, in the index and in `unsealed_`. Returns the
    /// segments refused as already indexed. Holds `flush_mtx_` and `mtx_`.
    size_t merge_seals_locked(const std::vector<Seal>& seals);
    /// Write the summaries a seal has made due (#233): one for each symbol that took in
    /// `book_summary_rows_` rows - more for a deep book - since its last. Without `mtx_`.
    void write_book_summaries(const std::vector<Seal>& seals);
    /// Whether write_book_summaries() will write a summary for `s`'s symbol after it: the same rule, the
    /// rows counted so far unchanged (#286).
    bool summary_due_after(const Seal& s) const;
    /// Where replay starts: the drain's position, or the oldest unsealed block's start if that is
    /// earlier - claiming a waiting block's rows would lose them in a crash. **With blocks waiting
    /// this position alone does not say which segments are durable** (#165 part 2a): a seal writes
    /// several drains into one segment positioned at the last of them, so a start judging by it
    /// removed segments whose earlier rows no replay from here brings back. The checkpoint names
    /// the seal epoch too, and `segment_vouched_for()` reads it. Holds `flush_mtx_` and `mtx_`.
    WalPosition claim_locked() const;
    /// Forget every unsealed block, for the paths that discard the stores. Holds both locks.
    void drop_unsealed_locked();
    /// Sync what this flush wrote, before anything claims it (#160): one `syncfs()` on the data
    /// directory, without `mtx_`. Returns 0, or the `errno`; always 0 under `--fsync-policy none`.
    int sync_segments();
    /// The WAL was just synced to its end, so the last checkpoint appended is on the device and
    /// retention may follow its claim - unless a sync has failed, after which no success vouches for
    /// anything (#160). Caller holds `mtx_`.
    void note_wal_synced();
    /// Whether a sync has failed in this process, so that no checkpoint may claim anything
    /// (`checkpoints_frozen_`). A WAL `fsync` that failed counts too, read from the writer's own
    /// count, so the freeze does not depend on which path saw it. Caller holds `mtx_`.
    bool checkpoints_frozen();
    /// Freeze the checkpoints and say so, once (#160). Caller holds `mtx_`.
    void freeze_checkpoints(const std::string& what_failed);
    /// At startup, before replay: remove the segments no surviving checkpoint vouches for (#160).
    void remove_unvouched_segments(const WALReplayer::LastCheckpoint& last);

    /// The flush tick's merges (#165 part 2b), after retention: a sync if something written or
    /// published since the last one waits for it, the inputs whose replacement is on the device and
    /// that no scan reads removed, what is on the device published, and more merged - in a tick
    /// that drained no more than `kSealRows` rows, for `compaction::kTickBudget`. Holds
    /// `flush_mtx_`, not `mtx_`.
    void compaction_step(size_t drained_rows);
    /// Read `inputs` whole and write them as one segment into a working directory beside them.
    bool stage_merge(const std::vector<SegmentMeta>& inputs);
    void publish_staged_merges();
    void remove_retired_inputs();
    /// Rename a merge's working directory to a segment's name no directory has.
    bool publish_merged_dir(SegmentMeta& output);
    /// A syncfs() of the data directory whatever `--fsync-policy` says: a merge removes segments
    /// that were on the device, so it may do so only once what replaces them is (#165 part 2b).
    /// Under `none` it is also what makes the last checkpoint durable. Holds `flush_mtx_`.
    int sync_for_merge();
    /// What a partition may merge now - up to `max_merges` in all, within `budget_end` - and when
    /// to look at it again.
    void look_at_partition(std::map<CompactionKey, CompactionPartition>::iterator it,
                           std::chrono::steady_clock::time_point now, uint64_t vouched_epoch,
                           uint64_t appended_epoch, size_t& merges, size_t max_merges,
                           std::chrono::steady_clock::time_point budget_end);
    /// A merge's sync failed: under a policy that syncs, the checkpoints freeze (#160); under
    /// `none`, which freezes nothing, merging stops.
    void merge_sync_failed(int err);
    /// Stop merging for the life of the process, and say why, once.
    void stop_merging(const std::string& why);
    /// A segment a seal (`arrived`), a merge or a rebuild added: its partition is looked at next.
    void note_segment_for_compaction(const SegmentMeta& meta,
                                     std::chrono::steady_clock::time_point now, bool arrived);
    /// Every indexed segment's partition, after open() and an install replaced the store.
    void note_store_for_compaction();
    /// `ob_segment_count` from the store itself, wherever the store is loaded or replaced (#176):
    /// set only after a flush's merge and a compaction, it read 0 after a restart, and after a
    /// snapshot install of 8 200 segments, until the next flush. Takes no engine lock: the store's
    /// index has its own.
    void publish_segment_count();
    /// Forget every merge in flight, for the paths that replace or discard the store: a name a
    /// retired input had may come back with the new store. Holds `flush_mtx_`.
    void drop_compaction_locked();
    /// At close(), after the final flush: remove every merge's working directory, and every
    /// replaced input no query still reads once the rename that replaced it is on the device, so a
    /// clean stop leaves nothing a build before part 2b would take for a segment and hold twice.
    /// Holds `flush_mtx_`, not `mtx_`.
    void finish_compaction_on_close();
    /// The directories of replaced inputs whose files are still on the disk, for a snapshot to
    /// leave out: a replica of any build then holds each row once. Holds `flush_mtx_`.
    std::vector<std::string> replaced_input_dirs() const;

    /// The seal epoch (#165 part 2a): bumped by every `write_seals()` that has something to write,
    /// stamped on the segments it writes, and named by a checkpoint written while rows wait in
    /// blocks. Restored at open to the highest the store or the last checkpoint knows, so a segment
    /// sealed after a restart can never be taken for one an old checkpoint vouched for. Under
    /// flush_mtx_.
    uint64_t seal_epoch_{0};

    /// What the flush tick's seals by age may be (#190 step 9). The tick's, under `flush_mtx_`.
    AgeSealCredit age_seal_credit_;
};

} // namespace ob
