// Feature: orderbook-dbengine — Engine facade (Requirements 7.3, 7.4, 7.5, 8.1, 8.3)
//
// The Engine owns and coordinates all subsystems:
//   WALWriter, SoABuffer map, ColumnarStore map, AggregationEngine, QueryEngine.
//
// apply_delta flow: WAL write → SoA buffer apply (gap detection) → enqueue for columnar flush.
// open():  replay WAL + rebuild columnar index + start background flush thread.
// close(): stop flush thread + final flush + flush_segment + WAL flush.

#include "orderbook/engine.hpp"
#include "orderbook/net.hpp"
#include "orderbook/timed_lock.hpp"
#include "orderbook/wall_clock.hpp"
#include "orderbook/thread_boundary.hpp"
#include "orderbook/level_payload.hpp"
#include "orderbook/crc32c.hpp"
#include "orderbook/durable_file.hpp"
#include "exchange_name.hpp"
#include "orderbook/logger.hpp"
#include "orderbook/wal_archive.hpp"

#include <algorithm>
#include <span>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <compare>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <random>
#include <stdexcept>
#include <set>
#include <thread>
#include <unordered_set>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace ob {

namespace fs = std::filesystem;

namespace {

/// The data directory's note of where its WAL lives, when that is not the data directory itself
/// (#186): what lets a start without --wal-dir, or with another one, see that the WAL is elsewhere
/// rather than begin an empty one. Not a directory, so no sweep of the data directory removes it,
/// and not a segment's file (is_segment_file()), so no snapshot carries it.
constexpr const char* kWalLocationFile = "wal_location";

/// A WAL is in `dir`: a wal_*.bin file or the identity beside them.
bool holds_wal(const std::filesystem::path& dir) {
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
        const std::string name = entry.path().filename().string();
        if ((name.rfind("wal_", 0) == 0 && entry.path().extension() == ".bin") ||
            name == "wal_identity") {
            return true;
        }
    }
    return false;
}

/// Where the WAL lives, and the refusals that keep a moved WAL from being a lost one (#186). Runs
/// before the WAL writer is built, since that opens - and creates - its first file.
///
/// A WAL on a filesystem of its own is the reason the option exists: on ext4 a write() of the WAL
/// waits for the journal, and a data directory of thousands of instruments keeps the journal busy
/// with the metadata of its segments' files - a one-level INSERT answered 1.1 s late, all of it in
/// the WAL append; with the WAL on an ext4 of its own, the same run's slowest was 11 ms.
std::string resolve_wal_dir(std::string_view base_dir, std::string_view wal_dir) {
    namespace fs = std::filesystem;
    std::error_code ec;
    const fs::path data  = fs::weakly_canonical(fs::absolute(fs::path(base_dir)), ec);
    const fs::path named = wal_dir.empty() ? data
                                           : fs::weakly_canonical(fs::absolute(fs::path(wal_dir)), ec);

    std::optional<fs::path> recorded;
    if (std::ifstream in(data / kWalLocationFile); in.is_open()) {
        std::string line;
        std::getline(in, line);
        if (line.empty()) {
            throw std::runtime_error("Engine: " + (data / kWalLocationFile).string() +
                                     " says nothing - it names the directory this data directory's "
                                     "WAL is in; restore it, or remove it if the WAL is here");
        }
        recorded = fs::path(line);
    }

    if (named == data) {
        // Without --wal-dir, or with the data directory itself: the WAL is here - unless the last
        // start put it elsewhere, and then an empty WAL here would lose every row not in a segment.
        if (recorded && *recorded != data) {
            throw std::runtime_error("Engine: the WAL of " + data.string() + " is in " +
                                     recorded->string() + ", where --wal-dir put it; start with "
                                     "--wal-dir " + recorded->string() + ", or move its wal_*.bin "
                                     "files and wal_identity here and remove " +
                                     (data / kWalLocationFile).string());
        }
        return std::string(base_dir);
    }

    // Inside the data directory, a WAL would be taken for a segment's directory: installing a
    // snapshot clears the data directory of everything not named wal_*, and so does a replica's
    // reset (#142).
    const auto [in_data, in_named] = std::mismatch(data.begin(), data.end(), named.begin(), named.end());
    (void)in_named;
    if (in_data == data.end()) {
        throw std::runtime_error("Engine: --wal-dir " + named.string() + " is inside --data-dir " +
                                 data.string() + ", which installing a snapshot clears of "
                                 "everything not named wal_*; give the WAL a directory outside it");
    }
    // A WAL in the data directory is this node's WAL: started on an empty one elsewhere, the node
    // would replay nothing, lose every row not in a segment yet, and take a new identity.
    if (holds_wal(data)) {
        throw std::runtime_error("Engine: the WAL is in " + data.string() + " and --wal-dir names " +
                                 named.string() + ": move its wal_*.bin files and wal_identity "
                                 "there first, or start without --wal-dir");
    }
    // And one the last start put somewhere else, unless it has been moved to the directory named.
    if (recorded && *recorded != named && !holds_wal(named)) {
        throw std::runtime_error("Engine: the WAL of " + data.string() + " is in " +
                                 recorded->string() + ", where --wal-dir put it, and " +
                                 named.string() + " holds none; start with --wal-dir " +
                                 recorded->string() + ", or move its files to " + named.string());
    }

    fs::create_directories(named, ec);
    if (ec) {
        throw std::runtime_error("Engine: cannot create --wal-dir " + named.string() + ": " +
                                 ec.message());
    }
    if (!recorded || *recorded != named) {
        fs::create_directories(data, ec);
        if (const int err = write_file_atomically((data / kWalLocationFile).string(), named.string());
            err != 0) {
            throw std::runtime_error("Engine: cannot write " + (data / kWalLocationFile).string() +
                                     ": " + std::strerror(err) + " - without it a start without "
                                     "--wal-dir could not tell the WAL is elsewhere");
        }
    }
    struct stat data_st{}, wal_st{};
    const bool own_filesystem = ::stat(data.c_str(), &data_st) == 0 &&
                                ::stat(named.c_str(), &wal_st) == 0 && data_st.st_dev != wal_st.st_dev;
    OB_LOG_INFO("engine", "WAL in %s - %s", named.c_str(),
                own_filesystem ? "a filesystem of its own, not the data directory's"
                               : "on the data directory's filesystem, so a WAL append still waits "
                                 "for the journal its segments' files keep busy");
    return named.string();
}

}  // namespace

Engine::Engine(std::string_view base_dir, uint64_t flush_interval_ns,
               FsyncPolicy fsync_policy,
               ReplicationConfig repl_config,
               ReplicationClientConfig repl_client_config,
               FailoverConfig failover_config,
               TTLConfig ttl_config,
               MultiMasterConfig mm_config,
               size_t wal_rotate_bytes,
               std::string_view wal_dir)
    : base_dir_(base_dir)
    , wal_dir_(resolve_wal_dir(base_dir, wal_dir))
    , flush_interval_ns_(flush_interval_ns)
    , fsync_policy_(fsync_policy)
    , wal_(wal_dir_, wal_rotate_bytes, fsync_policy)
    , combined_store_(base_dir)
    // The lookup takes mtx_ for one map read and releases it before the query runs. Handing
    // QueryEngine a reference to the buffer map instead was a data race: every write path inserts
    // into it, and an unordered_map insertion rehashes under a concurrent reader (#91). What it
    // hands back is an owning handle, so the buffer outlives a snapshot install that clears the
    // map while the query is still reading (#92).
    , query_engine_(std::make_unique<QueryEngine>(
          combined_store_,
          [this](const std::string& key) -> std::shared_ptr<SoABuffer> {
              // The map's own lock, shared, and not the engine's (#292): a read does not wait for a
              // writer's batch to find its book.
              std::shared_lock<std::shared_mutex> books(books_mtx_);
              auto it = buffers_.find(key);
              return (it == buffers_.end()) ? nullptr : it->second.buffer;
          },
          agg_))
    , repl_config_(std::move(repl_config))
    , repl_client_config_(std::move(repl_client_config))
    , failover_config_(std::move(failover_config))
    , ttl_config_(ttl_config)
    , mm_config_(std::move(mm_config))
{}

Engine::~Engine() {
    close();
}

namespace {

/// Put a book composed by price into a live buffer, through install_book() - whose seqlock protocol is
/// built on fences, which ThreadSanitizer cannot compile here.
void install_live_book(SoABuffer& buf, const ColumnarStore::PricedBook& book) {
    std::vector<Level> bids, asks;
    for (const SnapshotRow& r : book.rows) {
        Level level{};
        level.price = r.price;
        level.qty   = r.quantity;
        level.cnt   = r.order_count;
        (r.side == SIDE_BID ? bids : asks).push_back(level);
    }
    // A book composed by price is in each side's order with each price once; install_book() puts in
    // one that is not level by level, which keeps the order its search by halves needs (#268).
    if (!install_book(buf, bids.data(), bids.size(), asks.data(), asks.size(), book.as_of->sequence_number,
                      book.as_of->timestamp_ns)) {
        OB_LOG_WARN("engine", "live book of %s.%s restored from levels out of a side's order or with a price "
                              "twice: put in level by level, from %zu bid and %zu ask level(s)",
                    buf.symbol, buf.exchange, bids.size(), asks.size());
    }
}

}  // namespace

void Engine::restore_live_books() {
    const auto started = std::chrono::steady_clock::now();
    size_t restored = 0;
    size_t levels = 0;
    size_t from_summaries = 0;
    for (const auto& [symbol, exchange] : combined_store_.symbols()) {
        const ColumnarStore::PricedBook book =
            combined_store_.book_at_by_price(UINT64_MAX, symbol, exchange, MAX_LEVELS);
        if (!book.as_of) continue;   // a symbol whose rows are all past UINT64_MAX: none is
        std::lock_guard<std::mutex> lock(mtx_);
        install_live_book(get_or_create_buffer(symbol + "." + exchange, symbol.c_str(), exchange.c_str()),
                          book);
        ++restored;
        levels += book.rows.size();
        if (book.from_summary) ++from_summaries;
        OB_LOG_DEBUG("engine", "live book of %s.%s restored from history: %zu bid and %zu ask "
                               "price(s) held, as of %llu (seq %llu), %llu row(s) read after %s",
                     symbol.c_str(), exchange.c_str(), book.bid_prices, book.ask_prices,
                     static_cast<unsigned long long>(book.as_of->timestamp_ns),
                     static_cast<unsigned long long>(book.as_of->sequence_number),
                     static_cast<unsigned long long>(book.cost.kept),
                     book.from_summary ? "a summary" : "the first row");
    }
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - started).count();
    OB_LOG_INFO("engine", "live books restored: %zu symbol(s), %zu from a summary and %zu from the "
                          "first row, %zu level(s), in %lld ms",
                restored, from_summaries, restored - from_summaries, levels, static_cast<long long>(ms));
}

void Engine::restore_live_books_locked() {
    size_t restored = 0;
    for (const auto& [symbol, exchange] : combined_store_.symbols()) {
        if (dotted_exchange(exchange)) refuse_stored_exchange("adopted segment");
        const ColumnarStore::PricedBook book =
            combined_store_.book_at_by_price(UINT64_MAX, symbol, exchange, MAX_LEVELS);
        if (!book.as_of) continue;
        install_live_book(get_or_create_buffer(symbol + "." + exchange, symbol.c_str(), exchange.c_str()),
                          book);
        ++restored;
    }
    OB_LOG_INFO("engine", "live books restored from the store installed: %zu symbol(s)", restored);
}

bool Engine::summary_due_after(const Seal& s) const {
    if (book_summary_rows_ == 0 || s.metas.empty()) return false;
    const auto it = summary_progress_.find(s.store->symbol() + std::string(1, '\0') + s.store->exchange());
    const uint64_t rows   = (it == summary_progress_.end() ? 0 : it->second.rows) + s.rows;
    const size_t   prices = it == summary_progress_.end() ? 0 : it->second.prices;
    return rows >= std::max<uint64_t>(book_summary_rows_, kBookSummaryRowsPerPrice * prices);
}

void Engine::write_book_summaries(const std::vector<Seal>& seals) {
    if (book_summary_rows_ == 0) return;
    for (const Seal& s : seals) {
        if (s.metas.empty()) continue;
        const std::string& symbol   = s.store->symbol();
        const std::string& exchange = s.store->exchange();
        SummaryProgress& p = summary_progress_[symbol + std::string(1, '\0') + exchange];
        p.rows += s.rows;
        const uint64_t due =
            std::max<uint64_t>(book_summary_rows_, kBookSummaryRowsPerPrice * p.prices);
        if (p.rows < due) continue;
        const auto started = std::chrono::steady_clock::now();
        const ColumnarStore::SummaryWrite w =
            combined_store_.write_book_summary(symbol, exchange, s.metas.back().dir_path, s.sealed);
        const double ms = std::chrono::duration<double, std::milli>(
                              std::chrono::steady_clock::now() - started).count();
        if (w.written) {
            p.rows = 0;
            p.prices = w.prices;
            registry_.increment_counter("ob_book_summaries_written_total");
            if (w.from_sealed_rows) registry_.increment_counter("ob_book_summaries_from_sealed_rows_total");
            registry_.increment_counter("ob_book_summary_bytes_total", w.bytes);
            registry_.increment_counter("ob_best_track_bytes_total", w.track_bytes);
            OB_LOG_DEBUG("engine", "book summary %s.%s: %zu price(s) as of %llu, %zu bytes, from %llu "
                                   "row(s) %s, in %.2f ms; best track: %s",
                         symbol.c_str(), exchange.c_str(), w.prices,
                         static_cast<unsigned long long>(w.as_of_ts), w.bytes,
                         static_cast<unsigned long long>(w.rows_read),
                         w.from_sealed_rows ? "of the blocks its seal wrote" : "read back", ms,
                         w.track_why_not.empty()
                             ? (std::to_string(w.track_entries) + " entr" +
                                (w.track_entries == 1 ? "y, " : "ies, ") +
                                std::to_string(w.track_bytes) + " bytes").c_str()
                             : w.track_why_not.c_str());
        } else {
            OB_LOG_DEBUG("engine", "book summary %s.%s not written: %s", symbol.c_str(),
                         exchange.c_str(), w.why_not.c_str());
        }
    }
}

void Engine::open() {
    // Before anything restores a counter: the replay below seeds the tracker, and a record of this
    // node's own origin raises its counter while another origin's does not (#184).
    seq_tracker_.set_local_origin(mm_config_.enabled ? mm_config_.node_id : 0);

    // Which CRC32C runs is worth one line: it is a factor of twenty to fifty on the write path, and
    // there is no other way to tell from outside whether this binary found the instruction.
    //
    // The name comes from the header rather than from a conditional here. This line said "SSE4.2
    // instruction" on the hardware branch, which was true while exactly one architecture had one; a
    // second one makes it a claim about the CPU underneath, and a claim decided anywhere other than
    // where the dispatch is decided is a claim that can name the wrong instruction.
    OB_LOG_INFO("engine", "CRC32C implementation: %s", crc32c_implementation());

    // One line, because two behaviours an operator debugs are functions of this number and nothing
    // else reveals it: how much a crash replays, and what a retention pass can free - WAL files are
    // deleted whole, and only below the slowest connected replica's file.
    OB_LOG_INFO("engine", "WAL rotation threshold: %zu bytes", wal_.rotate_threshold());

    // The data directory, held open for syncfs() (#160). Before anything can flush, because the
    // replay below ends in one, and refused rather than tolerated: a node that cannot sync its
    // segments would write checkpoints claiming rows a power cut takes away.
    if (data_dir_fd_ < 0) {
        data_dir_fd_ = ::open(base_dir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (data_dir_fd_ < 0) {
            const int err = errno;
            throw std::runtime_error("Engine: cannot open the data directory " + base_dir_ +
                                     " to sync its segments: " + std::strerror(err));
        }
    }
    OB_LOG_INFO("engine", "Segments are %s before a checkpoint claims them (--fsync-policy %s)",
                fsync_policy_ == FsyncPolicy::NONE ? "not synced" : "synced with syncfs()",
                fsync_policy_ == FsyncPolicy::EVERY ? "every"
                    : fsync_policy_ == FsyncPolicy::NONE ? "none" : "interval");

    // Rebuild the columnar segment index first: the replay below needs it to tell
    // which records are already durable.
    combined_store_.open_existing();

    // Which WAL these segments' positions refer to, and which of them the log vouches for, before
    // anything reads them (#160). A segment written after the last checkpoint that survived is
    // removed here and rebuilt by the replay, so nothing below - the sequence counters, the replay
    // filter - learns anything from a segment a power cut may have left short.
    load_or_create_wal_identity();
    // The one pass over the whole WAL (#174): the last checkpoint, and with it the rest of what the
    // start below takes from the whole log - the last vector, the last held numbers, the epoch.
    WALReplayer tail_replayer(wal_dir_);
    WalStartRecords from_wal;
    const WALReplayer::LastCheckpoint last_checkpoint = tail_replayer.find_last_checkpoint(
        [&from_wal](const WALReplayContext& ctx) { from_wal.note(ctx); });
    const uint64_t wal_epoch = tail_replayer.last_epoch();
    remove_unvouched_segments(last_checkpoint);

    // The seal epoch continues from the highest anything names (#165 part 2a). Starting again at
    // zero would stamp the next seals with epochs the last checkpoint already vouches for, and a
    // crash before a new checkpoint would then keep segments nothing ever vouched for.
    {
        uint64_t highest = last_checkpoint.seal_epoch.value_or(0);
        for (const auto& meta : combined_store_.index()) {
            if (dotted_exchange(meta.exchange)) refuse_stored_exchange("segment");
            highest = std::max(highest, meta.seal_epoch);
        }
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);
        seal_epoch_ = highest;
        OB_LOG_INFO("engine", "Seal epoch continues from %llu",
                    static_cast<unsigned long long>(seal_epoch_));
        // Every segment left now is vouched for by a checkpoint that survived - the ones none did
        // were removed above - so a merge may take any of them (#165 part 2b).
        std::lock_guard<std::mutex> lock(mtx_);
        checkpoint_seal_epoch_ = highest;
        durable_seal_epoch_ = highest;
    }

    // The vector first, so the segments below know whether one was there: a segment received from
    // a peer needs it (#184, below). Both only ever raise, so the order changes nothing else.
    const bool vector_restored = restore_version_vector(from_wal);
    {
        // What this start writes down goes on from the log's own: the changes stand on the whole
        // vector they were read against, retention keeps its file, and the next whole one is weighed
        // against it (#189). Only a log without a usable vector needs a whole one first.
        std::lock_guard<std::mutex> lock(mtx_);
        vector_base_file_     = from_wal.vector.base_file().value_or(kNoVectorBase);
        vector_whole_bytes_   = from_wal.vector.whole_bytes();
        vector_changes_bytes_ = from_wal.vector.changes_bytes();
        vector_whole_due_     = !vector_restored;
    }

    // Segments written before per-origin numbers (#184), counted by the pass below: what decides
    // whether this start closes their numbering (#187).
    size_t legacy_segments = 0;

    // Restore the sequence counters from what is already durable in segments, before the
    // replay below adds what is durable only in the WAL. Both only ever raise, so the order
    // between them does not matter; skipping either hands out a number twice.
    //
    // From this node's own highest number in each segment (#184): the highest of every origin's,
    // which is all an older segment says, put holes in this node's stream when its peers wrote the
    // symbol too, and a peer's frontier does not pass a hole. And the frontier this node declares
    // for itself is the same number (#185): declared from every origin's highest, it claimed the
    // numbers its peers wrote, and every reconciliation scanned the WAL for records nobody wrote.
    {
        const uint16_t self = mm_config_.enabled ? mm_config_.node_id : 0;
        size_t own = 0, received = 0;
        for (const auto& meta : combined_store_.index()) {
            if (meta.max_sequence_number == 0) continue;   // written before numbers existed
            const std::string key = meta.symbol + "." + meta.exchange;
            if (!meta.has_own_max) {
                // Written before a segment said whose its rows were (#184). The counter goes on
                // above every origin's numbers in it, as it always did. Outside a mesh every row is
                // origin 0, and the frontier is the segment's highest, as it always was; in one, the
                // frontier is not declared - that claimed, for this node's own origin, every number
                // its peers wrote (#185), and every reconciliation then started a catch-up whose
                // redeliveries of the old numbering's gapped streams were stored twice (#187). That
                // numbering is closed once instead, after the tail replay below.
                seq_tracker_.raise_local(key, meta.max_sequence_number);
                if (!mm_config_.enabled) {
                    seq_tracker_.declare_frontier(key, self, meta.max_sequence_number);
                }
                ++legacy_segments;
                continue;
            }
            if (meta.own_origin == self) {
                // Everything this node minted up to that number is held: it assigned and applied
                // those records itself, so a hole in another origin's stream cannot hold its own
                // frontier down and report every write after a restart as a gap.
                if (meta.own_max_sequence > 0) {
                    seq_tracker_.raise_local(key, meta.own_max_sequence);
                    seq_tracker_.declare_frontier(key, self, meta.own_max_sequence);
                }
                // A merge that took in a peer's segment holds rows of this node's the number
                // above does not cover: as for a peer's segment, below.
                if (meta.has_received_rows && !vector_restored) {
                    seq_tracker_.raise_local(key, meta.max_sequence_number);
                    ++received;
                }
                ++own;
                continue;
            }
            // A peer's segment - a snapshot's, a migration's. Its own numbers are the sender's, not
            // this node's; but this node's earlier records can be in it, after a wipe and a
            // snapshot, and a counter continued from below them hands their numbers out again -
            // which every peer drops as the records it already holds. The vector says how far this
            // node's own went, and raised the counter from it above; without one, every origin's
            // highest is the only safe number, holes and all - the lesser harm until #177.
            if (!vector_restored) seq_tracker_.raise_local(key, meta.max_sequence_number);
            ++received;
        }
        OB_LOG_INFO("engine", "Sequence counters restored from segments: own=%zu legacy=%zu "
                              "received=%zu symbols=%zu%s",
                    own, legacy_segments, received, seq_tracker_.symbol_count(),
                    received > 0 && !vector_restored
                        ? " (the received ones raised the counter by every origin's numbers: no "
                          "vector said how far this node's own went)"
                        : "");
    }

    // What the replication manager announces to a replica asking `STREAMID?` (#101). Set here
    // rather than at each `make_unique<ReplicationManager>` site, so the one inside
    // `promote_to_primary()` gets it too - and set as a value rather than reached through
    // `engine_`, which the read loop would have to take `mtx_` to consult.
    repl_config_.wal_identity = wal_identity_;

    // What this node holds, from the last vector it wrote down. Before the tail replay, so
    // the tail can only raise it.
    restore_held_sequences(from_wal);

    // Replay the WAL tail — the records written after the last flush. Until this
    // existed, the replay callback was empty and every write acknowledged but not yet
    // flushed was lost on a crash, despite being in a fsynced WAL.
    const uint64_t replayed = replay_wal_tail(tail_replayer, last_checkpoint);

    // A mesh node's numbering from before per-origin numbers is closed once (#187): after the tail
    // replay, which holds the last of its numbers, and before anything new is written.
    if (mm_config_.enabled && legacy_segments > 0) close_legacy_numbering(legacy_segments);

    // Persist what was recovered before serving anything. Two reasons, and the first
    // is not optional: SELECT reads the columnar store and never the live SoA buffer,
    // so rows recovered into memory alone would be invisible to every query. The
    // second is that this flush appends a checkpoint, so the next open() has nothing
    // left to replay.
    if (replayed > 0) {
        OB_LOG_INFO("engine", "Persisting %llu recovered records before serving",
                    static_cast<unsigned long long>(replayed));
        flush_incremental();
    }

    // Then the live book from all of it (#235), before replication, the mesh or a client can write.
    restore_live_books();

    // What the flush tick's merges look at first: every partition the store holds (#165 part 2b).
    {
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);
        note_store_for_compaction();
    }
    publish_segment_count();

    // The epoch, the highest the first pass read: a promotion is the only writer of one, and the
    // failover manager that promotes starts below.
    current_epoch_.store(wal_epoch, std::memory_order_relaxed);

    // A node stopped while it joined is still joining (#215): it holds part of a stream, and
    // nothing before a primary says the catch-up ended changes that. Said here, before the failover
    // manager below can ask, because the first thing it may do is stand.
    if (const auto joining = joining_stream()) {
        registry_.set_gauge("ob_replica_joining", 1);
        OB_LOG_INFO("engine",
                    "this node was joining stream %" PRIu64 " (%s) when it stopped: it does not "
                    "stand for election until it catches up with a primary (#215) - %s",
                    joining->stream_id, joining->reason.c_str(), joining->path.c_str());
    }

    // Mutual exclusivity gate: MM mode and Replication mode are mutually exclusive.
    // In MM mode, ONLY MultiMasterManager is created.
    // In non-MM mode, ONLY ReplicationManager/ReplicationClient are created.
    if (mm_config_.enabled) {
        // Multi-master mode: ONLY create MultiMasterManager
        OB_LOG_INFO("engine", "Multi-master mode enabled: node_id=%u replication_port=%u",
                    mm_config_.node_id, mm_config_.replication_port);

        hlc_ = std::make_unique<HybridLogicalClock>(mm_config_.node_id);
        wal_.set_origin_node_id(mm_config_.node_id);
        mm_mgr_ = std::make_unique<MultiMasterManager>(mm_config_, *this, wal_);
        node_role_.store(NodeRole::MULTI_MASTER, std::memory_order_release);

        // Multi-master nodes always accept writes — reset read-only flag
        // that may have been set by FailoverManager's initial election.
        read_only_.store(false, std::memory_order_release);

        // Tell FailoverManager to skip election logic for multi-master nodes.
        if (failover_mgr_) {
            failover_mgr_->set_role(NodeRole::MULTI_MASTER);
        }

        // And tell the metrics registry, which nothing did. `set_node_role()` was called only from
        // promote_to_primary() and demote_to_replica(), neither of which a multi-master node runs,
        // so every metric it exported carried the default `node_role="standalone"`. An operator
        // scraping a three-node mesh saw three nodes each claiming to be alone — the one thing that
        // label exists to distinguish — while `ROLE` on the wire correctly answered MULTI_MASTER.
        // Two operator-facing signals disagreeing, and the metric was the wrong one. Found by
        // running scripts/bootstrap-cluster.sh and reading its own metrics endpoint.
        registry_.set_node_role("multi_master");

        mm_mgr_->start();

        // NOTE: ReplicationManager is NOT created in MM mode.
        // NOTE: ReplicationClient is NOT created in MM mode.
    } else {
        // Non-MM mode: create ReplicationManager if port configured (Requirement 7.4).
        if (repl_config_.port > 0) {
            repl_mgr_ = std::make_unique<ReplicationManager>(repl_config_, wal_, this);
            repl_mgr_->start();
        }

        // Start ReplicationClient if configured as replica (Requirement 7.4).
        if (repl_client_config_.primary_port > 0) {
            OB_LOG_INFO("engine", "starting ReplicationClient to %s:%u",
                        repl_client_config_.primary_host.c_str(), repl_client_config_.primary_port);
            repl_client_ = std::make_unique<ReplicationClient>(repl_client_config_, *this);
            repl_client_->start();
        } else {
            OB_LOG_INFO("engine", "ReplicationClient not started (primary_port=0)");
        }
    }

    // FailoverManager is independent but only used in non-MM mode.
    if (!failover_config_.coordinator.endpoints.empty() && !mm_config_.enabled) {
        OB_LOG_INFO("engine", "starting FailoverManager, node_id=%s",
                    failover_config_.coordinator.node_id.c_str());
        failover_mgr_ = std::make_unique<FailoverManager>(failover_config_, *this, registry_);
        failover_mgr_->start();
        node_role_.store(failover_mgr_->role(), std::memory_order_relaxed);
    }

    // The seal's sync in the background (#190), beside the flush thread; not under `none`, which
    // syncs nothing and so has nothing for it to do.
    if (fsync_policy_ != FsyncPolicy::NONE && !seal_sync_thread_.joinable()) {
        {
            std::lock_guard<std::mutex> lock(seal_sync_mtx_);
            seal_sync_stop_ = false;
        }
        seal_sync_thread_ = std::thread([this]() {
            run_thread_body("engine", "seal_sync_loop", [this] { seal_sync_loop(); });
        });
        name_thread(seal_sync_thread_, "ob-seal-sync");
    }

    // The WAL archive (#34), before the flush thread whose retention waits for it. Its lineage is the
    // one this start found or made, and a reopen may have begun another since the first open.
    if (!wal_archive_dir_.empty()) {
        const uint64_t identity = wal_identity_.load(std::memory_order_relaxed);
        if (!wal_archiver_) {
            wal_archiver_ = std::make_unique<WalArchiver>(
                wal_dir_, wal_archive_dir_, identity, [this] { return wal_.current_file_index(); },
                &registry_);
        } else {
            wal_archiver_->set_lineage(identity);
        }
        wal_archiver_->start();
        OB_LOG_INFO("engine", "WAL archive %s: every closed WAL file is copied there, retention removes "
                              "none it does not hold, and a file that has held a record for %u s is "
                              "rotated so that it gets there",
                    wal_archiver_->lineage_dir(identity).c_str(), wal_archive_interval_s_);
    }

    // The scan pool (#246, stage 2), before any query can run: one made by this open, given to the
    // query engine until close() takes it back.
    if (scan_threads_ > 0 && !scan_pool_) {
        scan_pool_ = std::make_unique<ScanPool>(scan_threads_, &registry_);
        scan_pool_->set_loop_load(loop_load_, loop_load_cpus_);
        query_engine_->set_scan_pool(scan_pool_.get());
    }

    // The removal of the WAL files retention lets go (#277), before the flush thread whose ticks ask
    // for it; under every policy, since `none` lets files go as well.
    if (!wal_removal_thread_.joinable()) {
        {
            std::lock_guard<std::mutex> lock(wal_removal_mtx_);
            wal_removal_stop_ = false;
        }
        wal_removal_thread_ = std::thread([this]() {
            run_thread_body("engine", "wal_removal_loop", [this] { wal_removal_loop(); });
        });
        name_thread(wal_removal_thread_, "ob-wal-removal");
    }

    // Start background flush thread.
    stop_flush_.store(false, std::memory_order_relaxed);
    flush_thread_ = std::thread([this]() {
        run_thread_body("engine", "flush_loop", [this] { flush_loop(); });
    });
    name_thread(flush_thread_, "ob-flush");
}

void Engine::set_loop_load(const LoopLoad* load, unsigned cpus) {
    loop_load_ = load;
    loop_load_cpus_ = cpus;
    if (scan_pool_) scan_pool_->set_loop_load(load, cpus);
    OB_LOG_DEBUG("engine", "scan pool divides against %zu client loop(s) on %u CPU(s)",
                 load == nullptr ? size_t{0} : load->loops(), cpus);
}

void Engine::set_scan_threads(unsigned threads) {
    scan_threads_ = threads;
    OB_LOG_DEBUG("engine", "scan pool set to %u thread(s)%s", threads,
                 threads == 0 ? ": every query reads on its own thread" : "");
}

void Engine::set_wal_archive(std::string dir, uint32_t interval_s) {
    wal_archive_dir_ = std::move(dir);
    wal_archive_interval_s_ = std::max<uint32_t>(interval_s, 1);
    OB_LOG_DEBUG("engine", "WAL archive set to %s, interval %u s",
                 wal_archive_dir_.empty() ? "(none)" : wal_archive_dir_.c_str(),
                 wal_archive_interval_s_);
}

void Engine::close() {
    // The scan pool first: no query reads after the server has stopped its loops, which is before it
    // closes the engine, so its threads have nothing left to read. The query engine is told before
    // the pool goes, so nothing can reach a pool that is gone.
    if (scan_pool_) {
        query_engine_->set_scan_pool(nullptr);
        scan_pool_->stop();
        scan_pool_.reset();
    }

    // Stop multi-master manager first (it broadcasts, so must stop before WAL/flush).
    if (mm_mgr_) {
        mm_mgr_->stop();
    }

    // Stop failover manager first (it may trigger role transitions).
    if (failover_mgr_) {
        failover_mgr_->stop();
    }

    // These two read the pointers without `mtx_`, which is safe only because of the order above:
    // `failover_mgr_->stop()` joins the monitor thread, and that thread is what starts a demotion.
    // After it, no `demote_to_replica()` can be running, so nothing else can be moving these
    // pointers out from under us. Reordering this block reintroduces #88's pair of callers - two
    // paths tearing down one replication object - so the order is a guarantee rather than a
    // preference. `stop()` is serialised and idempotent now, which makes a double stop harmless;
    // it does not make a use-after-free harmless.
    //
    // Stop replication client first (it calls apply_delta, so must stop before flush thread).
    if (repl_client_) {
        repl_client_->stop();
    }

    // Stop replication manager (no more broadcasts after this).
    if (repl_mgr_) {
        repl_mgr_->stop();
    }

    // Stop background flush thread.
    stop_flush_.store(true, std::memory_order_relaxed);
    // Wake any writers blocked on backpressure so they can exit.
    pending_cv_.notify_all();
    // Wake the flush thread itself, so join() does not wait out the interval.
    {
        std::lock_guard<std::mutex> lock(flush_stop_mtx_);
        flush_stop_cv_.notify_all();
    }
    if (flush_thread_.joinable()) {
        flush_thread_.join();
    }
    // The removals the last ticks asked for, done before close() returns (#277): a WAL directory left
    // as a stop before #277 left it.
    stop_wal_removal();
    // The archive's thread after the retention that read it.
    if (wal_archiver_) wal_archiver_->stop();

    // flush_mtx_ is taken after join(), never before: the flush thread holds it for
    // the duration of a tick, so taking it first would make this thread wait on the
    // very thread it is about to join.
    {
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);

        // Final flush of all pending rows under the lock (Phase A).
        {
            std::unique_lock<std::mutex> lock(mtx_);
            // The last vector a clean stop leaves is whole when changes were written since the last
            // whole one (#189): a build before #189 reads whole vectors only, and a downgrade starts
            // from a clean stop. Written here, before the final sync, whether or not the final flush
            // seals anything - a flush that seals nothing writes no checkpoint, and no vector.
            if (vector_changes_bytes_ > 0) {
                vector_whole_due_ = true;
                persist_version_vector_if_changed();
            }
            // Group commit: sync any remaining WAL records.
            //
            // Logged rather than thrown, and that is the difference between this call site and the
            // four below: `close()` runs on the shutdown path, so throwing here is #112 again from
            // the other end. What an operator gets instead is this line plus the counter, and the
            // shutdown still completes - which is what makes the next replay start from a file
            // rather than from nothing.
            if (!wal_.sync()) {
                OB_LOG_ERROR("engine", "close: the final WAL sync failed, so records this node "
                                       "acknowledged may not be on the disk");
            }
            flush_drain_pending();
        }

        // Phase B: segment I/O + merge. This closes every active segment, so the
        // second flush_segment() loop that used to follow was dead code. Reported rather than
        // thrown, like the sync above: this runs from the destructor, and an exception out of it
        // ends the process. The rows a failed write kept are in the WAL, which the next start
        // replays. The last tick's background sync first, so that its checkpoint comes before this
        // one's (#190).
        try {
            receive_seal_sync(/*wait=*/true);
            flush_write_and_merge(/*seal_all=*/true, kNoRowLimit);
        } catch (const std::exception& e) {
            OB_LOG_ERROR("engine", "close: the final flush could not write its segments (%s); the "
                                   "next start replays their rows from the WAL", e.what());
        }
        // Nothing a merge left behind that a build before part 2b would hold twice (#165 part 2b).
        finish_compaction_on_close();
    }

    // Flush WAL to disk. Same reasoning as above: shutdown reports, it does not throw.
    if (!wal_.flush()) {
        OB_LOG_ERROR("engine", "close: the closing WAL flush failed");
    }

    stop_seal_sync();

    // Last, because the final flush above syncs through it (#160). -1 afterwards, since the
    // destructor calls close() again.
    if (data_dir_fd_ >= 0) {
        ::close(data_dir_fd_);
        data_dir_fd_ = -1;
    }
}

std::size_t Engine::above_frontier_size(const std::string& key, uint16_t origin) {
    std::lock_guard<std::mutex> lock(mtx_);
    return seq_tracker_.above_frontier_size(key, origin);
}

std::vector<SequenceTracker::VectorEntry> Engine::export_version_vector(std::size_t limit,
                                                                       bool& truncated,
                                                                       uint64_t* covers) const {
    std::lock_guard<std::mutex> lock(vector_cache_mtx_);
    if (covers != nullptr) *covers = vector_cache_covers_;
    truncated = vector_cache_truncated_ || vector_cache_.size() > limit;
    if (truncated) {
        OB_LOG_DEBUG("engine", "Version vector not exportable: cached=%zu limit=%zu",
                     vector_cache_.size(), limit);
        return {};
    }
    return vector_cache_;
}

uint64_t Engine::version_vector_covers() const {
    std::lock_guard<std::mutex> lock(vector_cache_mtx_);
    return vector_cache_covers_;
}

void Engine::refresh_version_vector_cache() {
    // Caller holds mtx_. What moved is in what this exports, so the list is dropped with it - and
    // how far the list had got is how far the copy reaches.
    bool truncated = false;
    auto entries = seq_tracker_.export_vector(kMaxPersistedVectorEntries, truncated);
    const uint64_t covers = seq_tracker_.take_moved_frontiers().listings;
    vector_cache_index_.clear();
    for (std::size_t i = 0; i < entries.size(); ++i) {
        vector_cache_index_[entries[i].key][entries[i].origin] = i;
    }
    {
        std::lock_guard<std::mutex> lock(vector_cache_mtx_);
        vector_cache_           = std::move(entries);
        vector_cache_truncated_ = truncated;
        vector_cache_covers_    = covers;
    }
    // The entries have new places, and what moved is folded into them: what goes into the WAL next
    // is the whole copy (#189).
    vector_unwritten_.clear();
    vector_unwritten_flag_.assign(vector_cache_.size(), 0);
    vector_whole_due_ = true;
}

void Engine::update_version_vector_cache() {
    // Caller holds mtx_. A frontier only ever rises, and one that has risen from 0 never goes back
    // until reset() - which asks for the rebuild - so an update only changes an entry or appends
    // one, and a vector too large to state stays too large: nothing below needs doing for it.
    auto moved = seq_tracker_.take_moved_frontiers();
    if (moved.all) {
        refresh_version_vector_cache();
        OB_LOG_DEBUG("engine", "Version vector cache rebuilt: the tracker was reset or is new");
        return;
    }
    if (moved.moved.empty()) return;
    const auto started = std::chrono::steady_clock::now();
    std::size_t entries = 0;
    bool truncated = false;
    {
        std::lock_guard<std::mutex> lock(vector_cache_mtx_);
        if (!vector_cache_truncated_) {
            for (auto& e : moved.moved) {
                auto& origins = vector_cache_index_[e.key];
                const auto at = origins.find(e.origin);
                std::size_t i = 0;
                if (at != origins.end()) {
                    i = at->second;
                    vector_cache_[i].frontier = e.frontier;
                } else {
                    i = vector_cache_.size();
                    origins.emplace(e.origin, i);
                    vector_cache_.push_back(std::move(e));
                    vector_unwritten_flag_.push_back(0);
                }
                // And onto what the WAL's vector lacks (#189), once.
                if (vector_unwritten_flag_[i] == 0) {
                    vector_unwritten_flag_[i] = 1;
                    vector_unwritten_.push_back(i);
                }
            }
            if (vector_cache_.size() > kMaxPersistedVectorEntries) {
                // What the whole export says past the limit: nothing, rather than part of it - and
                // the next write down says so, once.
                vector_cache_.clear();
                vector_cache_index_.clear();
                vector_cache_truncated_ = true;
                vector_unwritten_.clear();
                vector_unwritten_flag_.clear();
                vector_whole_due_ = true;
            }
        }
        vector_cache_covers_ = moved.listings;
        entries   = vector_cache_.size();
        truncated = vector_cache_truncated_;
    }
    const auto took_us = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - started).count();
    OB_LOG_DEBUG("engine",
                 "Version vector cache updated: %zu frontier(s) moved, %zu entries%s, %lld us",
                 moved.moved.size(), entries, truncated ? " (too many to state)" : "",
                 static_cast<long long>(took_us));
}

void Engine::persist_version_vector_if_changed() {
    // Caller holds mtx_ — this runs from flush_write_and_merge() inside the block that merges
    // segments and appends the checkpoint. Taking mtx_ here instead deadlocked the flush
    // thread against itself: std::mutex is not recursive, and the stack showed the flush
    // thread waiting on a mutex it already held while every client write queued behind it.
    //
    // What moved, not the whole vector (#189). Every writer here waits for this lock, and at 50 000
    // (symbol, origin) entries the whole vector - copied from the tracker, serialised, written - held
    // it 8.7 - 9 ms and wrote 2 MB at every checkpoint that followed a frontier moving. The cache
    // knows what moved since the last vector written down, from the same list it is updated from; the
    // whole vector is written where a restart needs one to put the changes on.
    if (skip_vector_persistence_.load(std::memory_order_relaxed)) {
        update_version_vector_cache();                  // what peers are told still moves
        return;
    }
    update_version_vector_cache();
    const uint64_t held_version = seq_tracker_.held_version();
    const bool held_moved = held_version != held_version_written_;

    // An empty vector nothing has written down yet states nothing a missing one does not.
    if (vector_cache_.empty() && vector_base_file_ == kNoVectorBase) vector_whole_due_ = false;

    if (vector_cache_truncated_) {
        // Too many entries to write down - said when it became so, which asked for a whole vector.
        // A node with that many symbols will relearn by over-asking after a restart, which costs
        // traffic and drops duplicates.
        if (vector_whole_due_) {
            OB_LOG_WARN("engine",
                        "Version vector too large to persist (limit=%zu) — a restart will ask "
                        "peers for more than it needs", kMaxPersistedVectorEntries);
        }
        vector_whole_due_ = false;
    } else if (!vector_unwritten_.empty() || vector_whole_due_) {
        // Whole when a restart needs it: the changes after a whole vector stand on it, so it is the
        // first written in every WAL file - retention deletes whole files, older than the one that
        // holds the last checkpoint - and it is written again once the changes since outgrow it, or
        // when most of it moved anyway.
        const uint32_t file = wal_.current_position().file_index;
        const bool whole = vector_whole_due_ || file != vector_base_file_ ||
                           vector_changes_bytes_ >= vector_whole_bytes_ ||
                           vector_unwritten_.size() * 2 >= vector_cache_.size();
        // One record when a whole one fits, parts of one generation when it does not (#177); the
        // changes always in parts. One after another, in this critical section, which is what lets a
        // restart put them back together by their order - and from the cache, which is the vector
        // the tracker would export, not from a copy of it.
        const auto records =
            whole ? serialize_version_vector_records(vector_cache_, /*truncated=*/false,
                                                     ++vector_generation_written_)
                  : serialize_version_vector_changes(vector_cache_, vector_unwritten_,
                                                     ++vector_generation_written_);
        size_t bytes = 0;
        for (const auto& r : records) {
            if (r.record_type == WAL_RECORD_VERSION_VECTOR_CHANGES) {
                wal_.append_version_vector_changes(r.payload.data(), r.payload.size());
            } else if (r.record_type == WAL_RECORD_VERSION_VECTOR_PART) {
                wal_.append_version_vector_part(r.payload.data(), r.payload.size());
            } else {
                wal_.append_version_vector(r.payload.data(), r.payload.size());
            }
            bytes += r.payload.size();
        }
        if (whole) {
            // In one file with the checkpoint after it: only data rotates the WAL, and a vector's
            // records are not data.
            vector_base_file_     = file;
            vector_whole_bytes_   = bytes;
            vector_changes_bytes_ = 0;
            vector_whole_due_     = false;
        } else {
            vector_changes_bytes_ += bytes;
        }
        for (const std::size_t i : vector_unwritten_) vector_unwritten_flag_[i] = 0;
        OB_LOG_DEBUG("engine", "Persisted version vector %s: entries=%zu of %zu bytes=%zu records=%zu "
                               "file=%u",
                     whole ? "whole" : "changes", whole ? vector_cache_.size() : vector_unwritten_.size(),
                     vector_cache_.size(), bytes, records.size(), file);
        vector_unwritten_.clear();
    }

    // The held set goes with it. The frontier alone describes a node that followed every origin's
    // stream from its first record; anything that arrived out of order lives above the frontier,
    // and forgetting it across a restart turns catch-up's deliberate over-delivery back into
    // duplicate rows (#75). Written when it changed - the tracker counts that, and exports it from
    // the few (symbol, origin) that hold something (#189).
    if (held_moved) {
        bool held_truncated = false;
        const auto held = seq_tracker_.export_held(kMaxPersistedHeldRanges, held_truncated);
        if (held_truncated) {
            OB_LOG_WARN("engine",
                        "Held sequence set too large to persist in full (limit=%zu ranges) — a "
                        "restart may store duplicates for the numbers left out",
                        kMaxPersistedHeldRanges);
        }
        if (!held.empty()) {
            const auto held_payload = serialize_held_ranges(held);
            wal_.append_held_sequences(held_payload.data(), held_payload.size());
            OB_LOG_DEBUG("engine", "Persisted held sequences: entries=%zu bytes=%zu",
                         held.size(), held_payload.size());
        }
        held_version_written_ = held_version;
    }
}

void Engine::WalStartRecords::note(const WALReplayContext& ctx) {
    if (ctx.header.record_type == WAL_RECORD_HELD_SEQUENCES) {
        held.assign(ctx.payload, ctx.payload + ctx.payload_len);
        return;
    }
    vector.add(ctx);
}

void Engine::restore_held_sequences(const WalStartRecords& from_wal) {
    const std::vector<uint8_t>& last = from_wal.held;
    if (last.empty()) return;   // nothing was held when this node last wrote its state down

    std::vector<SequenceTracker::HeldRanges> held;
    if (!deserialize_held_ranges(last.data(), last.size(), held)) {
        OB_LOG_WARN("engine",
                    "Held sequence record unusable — a redelivered out-of-order record may be "
                    "stored twice");
        return;
    }

    std::size_t numbers = 0;
    for (const auto& entry : held) {
        for (const auto& [first, last_seq] : entry.ranges) numbers += last_seq - first + 1;
    }

    {
        std::unique_lock<std::mutex> lock(mtx_);
        seq_tracker_.import_held(held);
        held_version_written_ = seq_tracker_.held_version();   // what the WAL holds: not a change
    }
    OB_LOG_INFO("engine",
                "Restored held sequences from WAL: entries=%zu numbers=%zu — these are the "
                "out-of-order records a redelivery must not apply again",
                held.size(), numbers);
}

void Engine::discard_local_data_for_resync() {
    // Lock order is flush_mtx_ → mtx_ (pitfall 10). `flush_mtx_` guards the whole block because
    // clearing `stores_` destroys the ColumnarStore objects a concurrent Phase B may be iterating.
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    std::lock_guard<std::mutex> lock(mtx_);

    OB_LOG_INFO("engine", "clearing local data: it is not a prefix of the stream to be replayed");

    stores_.clear();
    drop_unsealed_locked();
    drop_compaction_locked();
    {
        std::unique_lock<std::shared_mutex> books(books_mtx_);   // #292
        buffers_.clear();
    }
    pending_rows_.clear();

    // And the sequence frontier, which is not part of any of the above — this is the line without
    // which the wipe and the dedup guard are incompatible. `SequenceTracker::import_own_vector()`
    // only ever raises a frontier, so a frontier left standing here claims records this function
    // has just deleted: the `REPLICATE 0 0` that follows a wipe then has **every** record dropped
    // as a duplicate and the store stays empty. Measured, before this line existed: 0 rows where 1
    // was replayed.
    //
    // The snapshot install has done this since bootstrap existed, for the same reason and
    // with the reason written on `reset()` itself. Before the dedup guard an over-claimed frontier
    // cost nothing here, which is why nothing noticed.
    seq_tracker_.reset();

    // Close and wipe the columnar store so stale rows cannot appear in a query.
    combined_store_.close();

    // Delete every columnar segment directory on disk, leaving the WAL files.
    {
        namespace fs = std::filesystem;
        std::error_code ec;
        for (auto& entry : fs::directory_iterator(base_dir_, ec)) {
            if (entry.is_directory() && entry.path().filename().string() != "." &&
                entry.path().filename().string() != "..") {
                const auto name = entry.path().filename().string();
                if (name.find("wal_") != 0) {
                    fs::remove_all(entry.path(), ec);
                }
            }
        }
    }

    combined_store_.open_existing();
    publish_segment_count();

    // The same as an install (#197): the store is empty and the WAL holds the discarded one's
    // records, which a restart would replay into it and a replica of this node would be streamed.
    // Thrown on: a replica that cannot begin a new lineage must not go on to replay into the old one.
    begin_wal_lineage_locked("the local data was discarded to replay from zero");
}

std::string Engine::replication_state_path() const {
    return repl_client_config_.state_file;
}

void Engine::discard_saved_replication_position() {
    const std::string path = replication_state_path();
    if (path.empty()) return;
    std::error_code ec;
    if (std::filesystem::remove(path, ec)) {
        OB_LOG_INFO("engine",
                    "discarded the saved replication position (%s): this node writes its own "
                    "records now, so its data is no longer a prefix of any primary's stream",
                    path.c_str());
    }
}

void Engine::load_or_create_wal_identity() {
    // With the WAL it names (#186): an empty WAL of a new directory is a new stream.
    const std::string path = wal_dir_ + "/wal_identity";

    std::ifstream in(path);
    if (in.is_open()) {
        uint64_t value = 0;
        in >> value;
        if (value != 0) {
            wal_identity_ = value;
            OB_LOG_INFO("engine", "WAL identity %llu",
                        static_cast<unsigned long long>(wal_identity_));
            return;
        }
        OB_LOG_WARN("engine", "wal_identity file present but unusable — generating a new one, so "
                              "positions recorded by the previous run are ignored");
    }

    // Random rather than derived from the path or the clock: two data directories restored from the
    // same backup must not agree, or one would trust the other's positions.
    std::random_device rd;
    uint64_t value = (static_cast<uint64_t>(rd()) << 32) ^ rd();
    if (value == 0) value = 1;   // 0 means "unknown" everywhere else
    wal_identity_ = value;

    // Durably, before any segment records it (#160): a power cut once brought this file back
    // empty, and the restart that followed stopped believing every position its segments carried.
    if (const int err = write_file_atomically(path, std::to_string(wal_identity_)); err != 0) {
        OB_LOG_WARN("engine",
                    "cannot write %s (%s) — recovery will fall back to comparing timestamps, which "
                    "is exact only while a symbol's timestamps increase",
                    path.c_str(), std::strerror(err));
        return;
    }
    OB_LOG_INFO("engine", "WAL identity %llu generated",
                static_cast<unsigned long long>(wal_identity_));
}

void Engine::begin_wal_lineage_locked(const char* why) {
    const uint64_t old_identity = wal_identity_.load(std::memory_order_relaxed);
    std::random_device rd;
    uint64_t fresh = 0;
    while (fresh == 0 || fresh == old_identity) {
        fresh = (static_cast<uint64_t>(rd()) << 32) ^ rd();
    }
    // Durably first, as at the first open (#160): a start that finds the old identity beside the new
    // lineage's files would trust positions its segments carry from a store that is gone.
    const std::string path = wal_dir_ + "/wal_identity";
    if (const int err = write_file_atomically(path, std::to_string(fresh)); err != 0) {
        throw std::runtime_error("Engine: cannot write " + path + " for a new WAL lineage: " +
                                 std::strerror(err));
    }
    wal_identity_.store(fresh, std::memory_order_relaxed);
    repl_config_.wal_identity = fresh;   // what a ReplicationManager made at a promotion announces
    if (repl_mgr_) {
        OB_LOG_WARN("engine", "A new WAL lineage on a node that serves replicas (%s): they are told "
                              "the old identity until this node restarts", why);
    }

    // Past a ROTATE record, into a file of its own, and nothing before it: what retention leaves
    // once it has taken the start of a log - so a request for the start is WAL_TRUNCATED.
    wal_.rotate();
    const WalPosition first = wal_.current_position();
    // With a WAL archive (#34), the old lineage's files go there before they go from here: they are
    // removed now rather than by retention, which would have waited for the archive. Under the lock,
    // which is what it costs - a lineage begins at a snapshot install or a resync, when the files the
    // archive lacks are the last one or two - and in the old lineage's directory, since the archiver
    // is told the new one only once they are gone.
    if (wal_archiver_) {
        const auto began = std::chrono::steady_clock::now();
        const WalArchiver::Pass pass = wal_archiver_->archive_closed(old_identity, first.file_index);
        const double ms =
            std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - began).count();
        const std::string old_dir = wal_archiver_->lineage_dir(old_identity);
        if (pass.failure.empty()) {
            OB_LOG_INFO("engine", "The old WAL lineage is in the archive, %s, before its files are "
                                  "removed: %zu file(s) copied, %zu already there, in %.1f ms",
                        old_dir.c_str(), pass.archived, pass.present, ms);
        } else {
            OB_LOG_ERROR("engine", "The WAL archive %s lacks the old lineage's files from file %u (%s), "
                                   "and they are removed with it: a restore to a moment before this one "
                                   "cannot replay them",
                         old_dir.c_str(), wal_archiver_->archived_before(), pass.failure.c_str());
        }
    }
    size_t removed = 0;
    {
        // Not beside the removal thread (#277): one walk of the directory at a time.
        std::lock_guard<std::mutex> removing(wal_removing_mtx_);
        removed = wal_.truncate_before(first.file_index);
    }
    if (wal_archiver_) wal_archiver_->set_lineage(fresh);
    if (const int err = sync_directory(wal_dir_); err != 0) {
        OB_LOG_WARN("engine", "The WAL directory %s could not be synced after the old lineage's files "
                              "were removed (%s): a power cut may bring some back",
                    wal_dir_.c_str(), std::strerror(err));
    }

    // Nothing below `first` exists any more, and nothing the store holds is owed to a record below
    // it. The vector is written whole next, into the new file: its base was in a removed one.
    drained_up_to_ = first;
    if (!checkpoints_frozen()) {
        durable_up_to_   = first;
        retention_floor_ = first;
    }
    vector_base_file_ = kNoVectorBase;
    vector_whole_due_ = true;

    OB_LOG_INFO("engine",
                "A new WAL lineage (%s): identity %016llx after %016llx, begun at file %u; %zu file(s) "
                "of the old one removed, so a replica asking for the log from the start is sent a "
                "snapshot (#197)",
                why, static_cast<unsigned long long>(fresh),
                static_cast<unsigned long long>(old_identity), first.file_index, removed);
}

void Engine::publish_wal_archive_gauges() {
    // From the flush thread rather than the archiver's, and from two atomics: a pass that never
    // ends - a copy hung on its device - shows here as files waiting, which its own thread could
    // not say. The closed files the archive lacks are the ones from its floor to the writer's file,
    // all still here, since retention keeps them.
    const uint32_t current = wal_.current_file_index();
    const uint32_t held = wal_archiver_->archived_before();
    const uint32_t pending = current > held ? current - held : 0;
    int64_t oldest_s = 0;
    if (pending > 0) {
        // The oldest has waited since it was last written, which is when it was closed.
        struct stat st{};
        if (::stat((wal_dir_ + "/" + wal_file_basename(held)).c_str(), &st) == 0) {
            const auto now_s = static_cast<int64_t>(wall_clock_ns() / 1'000'000'000ULL);
            oldest_s = std::max<int64_t>(0, now_s - static_cast<int64_t>(st.st_mtime));
        }
    }
    registry_.set_gauge("ob_wal_archive_pending_files", static_cast<int64_t>(pending));
    registry_.set_gauge("ob_wal_archive_oldest_pending_seconds", oldest_s);
}

void Engine::rotate_for_the_archive_locked() {
    // Caller holds mtx_, from the flush tick.
    const WalPosition at = wal_.current_position();
    if (at.file_index != archive_seen_file_) {
        // A file closed since the last tick - at its size, for a lineage or for this - is copied
        // now rather than at the archiver's next pass.
        archive_seen_file_ = at.file_index;
        archive_record_seen_at_ = {};
        wal_archiver_->wake();
    }
    if (at.offset == 0) return;   // nothing in the file yet
    const auto now = std::chrono::steady_clock::now();
    if (archive_record_seen_at_ == std::chrono::steady_clock::time_point{}) {
        archive_record_seen_at_ = now;
        return;
    }
    if (now - archive_record_seen_at_ < std::chrono::seconds(wal_archive_interval_s_)) return;

    // What a restore can lose with this node (#34, 1.3): records reach the archive within the
    // interval and a tick, however slowly the file fills. The call the writer makes at its size.
    wal_.rotate();
    const WalPosition next = wal_.current_position();
    if (next.file_index == at.file_index) {
        // The marker could not be written, which rotate() has said. Again after the interval, not
        // at every tick.
        archive_record_seen_at_ = now;
        OB_LOG_WARN("engine", "WAL file %u was not rotated for the archive; tried again in %u s",
                    at.file_index, wal_archive_interval_s_);
        return;
    }
    OB_LOG_DEBUG("engine", "Rotated WAL file %u at %u bytes for the archive: it held a record for "
                           "%u s; writing to file %u",
                 at.file_index, at.offset, wal_archive_interval_s_, next.file_index);
    archive_seen_file_ = next.file_index;
    archive_record_seen_at_ = {};
    wal_archiver_->wake();
}

bool Engine::restore_version_vector(WalStartRecords& from_wal) {
    // Caller holds nothing: this runs from open() before the flush thread exists.
    // From the whole log, not the tail: the vector is written next to a checkpoint, so
    // replay_after_checkpoint() would usually skip it.
    std::optional<std::vector<SequenceTracker::VectorEntry>>& last = from_wal.vector.vector();
    if (!last) {
        if (from_wal.vector.unusable()) {
            OB_LOG_WARN("engine", "Persisted version vector unusable — asking peers for everything");
        } else {
            OB_LOG_INFO("engine", "No version vector in the WAL — this node will ask peers for "
                                  "everything they have");
        }
        return false;
    }

    std::vector<SequenceTracker::VectorEntry> entries = std::move(*last);
    size_t own_raised = 0;
    {
        std::unique_lock<std::mutex> lock(mtx_);
        seq_tracker_.import_own_vector(entries);
        // This node's own frontier is a number it minted, so its counter continues above it - as an
        // adopted snapshot's does (#184). Needed now that a segment received from a peer no longer
        // raises the counter by every origin's numbers: after a wipe and a snapshot, this node's
        // earlier records are in those segments, and only the vector says how far its own went.
        const uint16_t self = mm_config_.enabled ? mm_config_.node_id : 0;
        for (const auto& e : entries) {
            if (e.origin != self) continue;
            seq_tracker_.raise_local(e.key, e.frontier);
            ++own_raised;
        }
        refresh_version_vector_cache();   // safe: refresh does not touch mtx_
    }
    OB_LOG_INFO("engine", "Restored version vector from WAL: entries=%zu, %zu of them this node's own, "
                          "%zu set(s) of changes on the last whole one",
                entries.size(), own_raised, from_wal.vector.changes_applied());
    return true;
}

bool Engine::observe_sequence(DeltaUpdate& delta, uint16_t origin, const std::string& key) {
    // Caller holds mtx_, and passes the "SYMBOL.EXCHANGE" key it already built. Building it
    // again here would add a heap allocation to every write for nothing.
    const SequenceTracker::Decision d = seq_tracker_.observe(key, origin,
                                                             delta.sequence_number);
    delta.sequence_number = d.sequence_number;

    if (d.gap) {
        // First time this engine has ever written one of these: the record type is as old as
        // the WAL format, but nothing assigned sequence numbers, so the check that produces it
        // could never fire.
        OB_LOG_WARN("engine", "Sequence gap: symbol=%s.%s origin=%u expected=%llu got=%llu",
                    delta.symbol, delta.exchange, static_cast<unsigned>(origin),
                    static_cast<unsigned long long>(d.expected),
                    static_cast<unsigned long long>(d.sequence_number));
        registry_.increment_counter("ob_sequence_gaps_detected");
    }
    return d.gap;
}

void Engine::stamp_sequence(DeltaUpdate& delta, uint16_t origin, const std::string& key) {
    if (observe_sequence(delta, origin, key)) {
        wal_.append_gap(delta.sequence_number, delta.timestamp_ns);
    }
}

ob_status_t Engine::apply_delta(const DeltaUpdate& delta_in, const Level* levels) {
    return apply_delta_impl(delta_in, levels, DuplicatePolicy::Apply, /*multi_master=*/false);
}

ob_status_t Engine::replace_side(const DeltaUpdate& delta_in, const Level* levels) {
    return apply_delta_impl(delta_in, levels, DuplicatePolicy::Apply, /*multi_master=*/false,
                            /*replace_side=*/true);
}

ob_status_t Engine::apply_delta_replicated(const DeltaUpdate& delta_in, const Level* levels) {
    return apply_delta_impl(delta_in, levels, DuplicatePolicy::DropIfSeen, /*multi_master=*/false);
}

ob_status_t Engine::apply_delta_mm(const DeltaUpdate& delta_in, const Level* levels) {
    return apply_delta_impl(delta_in, levels, DuplicatePolicy::Apply, /*multi_master=*/true);
}

void Engine::apply_deltas(std::span<const ClientWrite> writes, std::span<WriteOutcome> outcomes) {
    apply_local_writes(writes, outcomes, DuplicatePolicy::Apply, /*multi_master=*/false);
}

void Engine::apply_deltas_mm(std::span<const ClientWrite> writes,
                             std::span<WriteOutcome> outcomes) {
    apply_local_writes(writes, outcomes, DuplicatePolicy::Apply, /*multi_master=*/true);
}

ob_status_t Engine::apply_delta_impl(const DeltaUpdate& delta_in, const Level* levels,
                                     DuplicatePolicy policy, bool multi_master, bool replace_side) {
    // A batch of one. What a write that could not be applied threw is carried in the outcome
    // rather than thrown out of the batch, so it is thrown here - with the text it always had,
    // because that text is what a client is answered with.
    ClientWrite write{&delta_in, levels};
    write.replace_side = replace_side;
    WriteOutcome outcome;
    apply_local_writes(std::span<const ClientWrite>(&write, 1),
                       std::span<WriteOutcome>(&outcome, 1), policy, multi_master);
    if (!outcome.error.empty()) throw std::runtime_error(outcome.error);
    return outcome.status;
}

namespace {

/// Where a write of a batch stands. Everything not `Final` when a batch is abandoned - an
/// allocation failure before its WAL write - is refused with the reason, because a write that is
/// neither answered nor refused would be answered `OK` by default.
enum class WriteState : uint8_t { Undecided, Final, Admitted, InWal };

/// One thread's working space for a batch, reused so that a write allocates nothing once these
/// have grown to a read's size - the per-write key string included, which `apply_delta()` built
/// from temporaries on every call. Per thread rather than a member, because the multi-master path
/// reads it after `mtx_` is released and another reactor may be writing by then.
struct BatchScratch {
    std::vector<DeltaUpdate>     deltas;
    std::vector<std::string>     keys;
    std::vector<HLCTimestamp>    hlcs;
    std::vector<WriteState>      state;
    std::vector<WalDelta>        records;
    std::vector<size_t>          write_of;   // the write each WAL record belongs to
    std::vector<WalBatchOutcome> wal;
    /// The levels each write is applied with: the caller's, or - for an update that replaces its
    /// side - `combined[i]`, the caller's and the removals the engine added (#233, MREPLACE). Here
    /// because the multi-master path reads them after `mtx_` is released.
    std::vector<const Level*>    levels;
    std::vector<std::vector<Level>> combined;
    bool                         in_use{false};
};

thread_local BatchScratch batch_scratch;

/// The levels each admitted write of a batch is applied with: the caller's, or, for an update that
/// replaces its side (`ClientWrite::replace_side`), a level of quantity 0 for every price the side
/// holds when the write is applied and the update does not name, followed by the caller's.
///
/// The removals first, because a record is applied in order - here, on a replica, in a replay - and
/// a full side has no room for a price it does not hold: a side of 1000 replaced by 1000 others
/// worse than all of them took none of them and then removed the 1000 it had, which is how the
/// first test of a full side found it. Their order against the update's own levels changes nothing
/// else: they name different prices.
///
/// "When the write is applied": a batch is applied in memory only after its WAL write, so a replace
/// that follows another write to its side in the same batch is planned on a copy of the side with
/// that write applied. The copy does not model the eviction a full side makes: it can only hold
/// more prices than the book, and a removal of a price the book no longer holds is `OB_OK` and
/// changes nothing. The opposite error, a price the book holds and no removal names, cannot happen.
///
/// The removals are written best first, in the side's own order, so a record is the same on every
/// run. Returns how many were added. Caller holds `mtx_`; `live_side` reads the book under it.
template <typename LiveSide>
size_t plan_side_replacements(std::span<const ClientWrite> writes, BatchScratch& s,
                              LiveSide&& live_side) {
    const size_t n = writes.size();
    s.levels.resize(n);
    bool any = false;
    for (size_t i = 0; i < n; ++i) {
        s.levels[i] = writes[i].levels;
        any = any || (writes[i].replace_side && s.state[i] == WriteState::Admitted);
    }
    if (!any) return 0;

    // Only the sides a replace in this batch names are followed.
    std::set<std::pair<std::string, uint8_t>> replaced;
    for (size_t i = 0; i < n; ++i) {
        if (writes[i].replace_side && s.state[i] == WriteState::Admitted) {
            replaced.emplace(s.keys[i], s.deltas[i].side);
        }
    }
    std::map<std::pair<std::string, uint8_t>, std::unordered_set<int64_t>> held;
    if (s.combined.size() < n) s.combined.resize(n);
    size_t removed_total = 0;
    for (size_t i = 0; i < n; ++i) {
        if (s.state[i] != WriteState::Admitted) continue;
        DeltaUpdate& delta = s.deltas[i];
        const auto id = std::make_pair(s.keys[i], delta.side);
        if (replaced.count(id) == 0) continue;
        auto [entry, fresh] = held.try_emplace(id);
        std::unordered_set<int64_t>& prices = entry->second;
        if (fresh) {
            if (const SoASide* side = live_side(s.keys[i], delta.side)) {
                for (uint32_t k = 0; k < side->depth; ++k) prices.insert(side->prices[k]);
            }
        }
        const Level* named = writes[i].levels;
        if (!writes[i].replace_side) {
            for (uint16_t k = 0; k < delta.n_levels; ++k) {
                if (named[k].qty == 0) {
                    prices.erase(named[k].price);
                } else {
                    prices.insert(named[k].price);
                }
            }
            continue;
        }

        std::unordered_set<int64_t> in_update;
        for (uint16_t k = 0; k < delta.n_levels; ++k) in_update.insert(named[k].price);
        std::vector<int64_t> removals;
        for (const int64_t price : prices) {
            if (in_update.count(price) == 0) removals.push_back(price);
        }
        if (delta.side == SIDE_BID) {
            std::sort(removals.begin(), removals.end(), std::greater<>());
        } else {
            std::sort(removals.begin(), removals.end());
        }

        std::vector<Level>& combined = s.combined[i];
        combined.clear();
        for (const int64_t price : removals) combined.push_back(Level{price, 0, 0, 0});
        combined.insert(combined.end(), named, named + delta.n_levels);
        // At most the update's MAX_LEVELS and the book's: well inside the record's 16-bit count.
        if (combined.size() > std::numeric_limits<uint16_t>::max()) {
            throw std::length_error("Engine: a side replacement of " +
                                    std::to_string(combined.size()) + " levels");
        }
        const uint16_t written = delta.n_levels;
        delta.n_levels = static_cast<uint16_t>(combined.size());
        s.levels[i] = combined.data();

        prices.clear();
        for (const Level& level : combined) {
            if (level.qty != 0) prices.insert(level.price);
        }
        removed_total += removals.size();
        OB_LOG_DEBUG("engine", "replace side %s %s: %u level(s) written, %zu removed",
                     s.keys[i].c_str(), delta.side == SIDE_BID ? "bid" : "ask",
                     static_cast<unsigned>(written), removals.size());
    }
    return removed_total;
}

/// The thread's scratch, or a fresh one if the thread's is in use. Nothing re-enters the write
/// path from inside it today - the subscribers are queued to, the replicas and the peers are
/// buffered to - and a re-entry would overwrite the batch it interrupted without a word, so the
/// fresh one is what that assumption costs when it expires rather than a corruption.
class ScratchLease {
public:
    ScratchLease() {
        if (!batch_scratch.in_use) {
            batch_scratch.in_use = true;
            scratch_ = &batch_scratch;
        } else {
            fallback_ = std::make_unique<BatchScratch>();
            scratch_  = fallback_.get();
        }
    }
    ~ScratchLease() {
        if (scratch_ == &batch_scratch) batch_scratch.in_use = false;
    }
    ScratchLease(const ScratchLease&)            = delete;
    ScratchLease& operator=(const ScratchLease&) = delete;
    BatchScratch& operator*() { return *scratch_; }

private:
    BatchScratch*                 scratch_{nullptr};
    std::unique_ptr<BatchScratch> fallback_;
};

} // namespace

void Engine::apply_local_writes(std::span<const ClientWrite> writes,
                                std::span<WriteOutcome> outcomes, DuplicatePolicy policy,
                                bool multi_master) {
    if (outcomes.size() < writes.size()) {
        throw std::invalid_argument("Engine::apply_local_writes: " +
                                    std::to_string(outcomes.size()) + " outcome(s) for " +
                                    std::to_string(writes.size()) + " write(s)");
    }
    const size_t n = writes.size();
    if (n == 0) return;
    for (size_t i = 0; i < n; ++i) {
        outcomes[i].status = OB_OK;
        outcomes[i].error.clear();
    }

    ScratchLease lease;
    BatchScratch& s = *lease;

    // Refuse everything this batch has not decided yet. Only an allocation can get here, and only
    // before the WAL write: nothing refused this way reached the file.
    const auto abandon = [&](const std::exception& e) {
        for (size_t i = 0; i < n; ++i) {
            if (s.state[i] != WriteState::Final) outcomes[i].error = e.what();
        }
    };

    s.state.assign(n, WriteState::Undecided);

    // Where a slow write's time went (#186): the wait for the lock, the hold, and inside the hold
    // the wait for room in the pending queue and the WAL append. Declared before the lock, so it
    // says it after the lock is released.
    struct WriteTiming {
        using Clock = std::chrono::steady_clock;
        Clock::time_point asked{Clock::now()};
        Clock::time_point held{}, room_from{}, room_to{}, wal_from{}, wal_to{}, released{};
        size_t writes{0};
        bool wal_beside_data{false};
        ~WriteTiming() {
            const auto end = released == Clock::time_point{} ? Clock::now() : released;
            const auto ms = [](Clock::time_point a, Clock::time_point b) {
                return std::chrono::duration<double, std::milli>(b - a).count();
            };
            if (held == Clock::time_point{}) return;
            const double waited = ms(asked, held), total = ms(held, end);
            if (waited < kSlowLockMs && total < kSlowLockMs) return;
            const double room = room_to == Clock::time_point{} ? 0.0 : ms(room_from, room_to);
            const double wal  = wal_to == Clock::time_point{} ? 0.0 : ms(wal_from, wal_to);
            // A WAL append that long is the filesystem's (#186): on ext4 write() waits for the
            // journal, which a data directory's segments keep busy - unless the WAL has one of its own.
            const bool hint = wal_beside_data && wal >= kSlowLockMs;
            OB_LOG_WARN("engine", "A batch of %zu write(s) waited %.1f ms for the engine lock and "
                                  "held it %.1f ms - %.1f ms of it waiting for room (in the pending "
                                  "queue, or for the WAL to reach the device), %.1f ms in the WAL "
                                  "append%s",
                        writes, waited, total, room, wal,
                        hint ? "; a WAL on a filesystem of its own (--wal-dir) does not wait for "
                               "the data directory's journal"
                             : "");
        }
    } timing;
    timing.writes = n;
    timing.wal_beside_data = wal_dir_ == base_dir_;
    std::unique_lock<std::mutex> lock(mtx_);
    timing.held = WriteTiming::Clock::now();

    // 0. Closed by a demotion (#204) after these passed the server's read-only check. Under this
    //    lock, so a demotion either finds the batch already in the WAL and the stream, or the
    //    batch finds writes closed - never a write answered OK that no replica was sent.
    if (policy == DuplicatePolicy::Apply && writes_closed_.load(std::memory_order_relaxed)) {
        for (size_t i = 0; i < n; ++i) {
            outcomes[i].status = OB_ERR_READ_ONLY;
            s.state[i] = WriteState::Final;
        }
        OB_LOG_DEBUG("engine", "Refusing a batch of %zu write(s): this node has stepped down", n);
        return;
    }

    // 1. What a single write checked before it waited for room, per write and in order.
    size_t admitted = 0;
    try {
        s.deltas.resize(n);
        s.keys.resize(n);
        if (multi_master) s.hlcs.resize(n);
        for (size_t i = 0; i < n; ++i) {
            // A copy, because the sequence number is stamped below and the caller's update is
            // not ours to modify. The key is built once, into a string that keeps its capacity,
            // and reused by the migrated-symbol check, the duplicate check and the sequence
            // tracker.
            DeltaUpdate& delta = s.deltas[i];
            delta = *writes[i].update;
            const std::string_view exchange(delta.exchange, strnlen(delta.exchange, sizeof(delta.exchange)));
            if (dotted_exchange(exchange)) {
                outcomes[i].status = OB_ERR_INVALID_ARG;
                s.state[i] = WriteState::Final;
                continue;
            }
            std::string& key = s.keys[i];
            key.assign(delta.symbol);
            key += '.';
            key += exchange;

            // A write taken on an adoption (#196) is stored only while that adoption stands. The
            // server let it through without this lock, and one abandoned since has had its rows
            // dropped: a row stored now would stay on a shard that neither owns nor adopts it.
            if (writes[i].adoption != 0) {
                const auto a = adoptions_.find(key);
                if (a == adoptions_.end() || a->second != writes[i].adoption) {
                    OB_LOG_WARN("engine", "Refusing a write of %s taken on adoption %llu, which no "
                                          "longer stands",
                                key.c_str(), static_cast<unsigned long long>(writes[i].adoption));
                    outcomes[i].status = OB_ERR_NOT_OWNER;
                    s.state[i] = WriteState::Final;
                    continue;
                }
            }
            // Reject writes to migrated symbols (Requirement 6.6).
            if (!migrated_symbols_.empty() && migrated_symbols_.count(key)) {
                OB_LOG_WARN("engine", "Rejecting write to migrated symbol: symbol_key=%s",
                            key.c_str());
                outcomes[i].status = OB_ERR_MIGRATED;
                s.state[i] = WriteState::Final;
                continue;
            }
            // And, for now, to one that is moving (#196): here, under the lock the WAL append
            // takes, so none is taken after the migration's last copy.
            if (!frozen_symbols_.empty() && frozen_symbols_.count(key)) {
                OB_LOG_DEBUG("engine", "Refusing a write of %s: it is moving to another shard",
                             key.c_str());
                outcomes[i].status = OB_ERR_MOVING;
                s.state[i] = WriteState::Final;
                continue;
            }

            // Drop what we already applied, before the WAL append, before any state change, and
            // before the backpressure wait - a record that is about to be discarded should not
            // queue behind the flush thread.
            //
            // Checked once, here, as a single write checked it, and exact for the batches this
            // policy is given: the replication client applies one record at a time, and it is the
            // only writer on a replica. A batch of replicated records would need the check where
            // the number is observed as well, because two copies of one record in one batch both
            // pass this one - the day such a batch exists, that is where it goes.
            //
            // Catch-up over-delivers on purpose, and since #101 it over-delivers by design: a
            // replica resuming from its saved position is handed up to ten seconds of records it
            // already holds, because `repl_state.txt` is written on a timer while the confirmed
            // position advances per record. Storage is append-only, so without this the restart
            // saving would be paid for in duplicated rows. `apply_remote_delta()` has had the same
            // guard for the mesh since the measurement in #61's wake turned 9 written rows into 25
            // stored ones.
            if (policy == DuplicatePolicy::DropIfSeen && delta.sequence_number != 0 &&
                seq_tracker_.has_seen(key, mm_config_.node_id, delta.sequence_number)) {
                OB_LOG_DEBUG("engine",
                             "Dropping duplicate replicated record: sym=%s origin=%u seq=%llu",
                             key.c_str(), static_cast<unsigned>(mm_config_.node_id),
                             static_cast<unsigned long long>(delta.sequence_number));
                registry_.increment_counter("ob_replication_duplicates_dropped");
                s.state[i] = WriteState::Final;
                continue;
            }
            s.state[i] = WriteState::Admitted;
            ++admitted;
        }
    } catch (const std::exception& e) {
        abandon(e);
        return;
    }
    if (admitted == 0) return;

    // 2. Backpressure: one wait for the batch, with the predicate a single write uses. This is
    //    the one place the lock may be released before the batch is in the WAL - and nothing is
    //    numbered yet, so nothing numbered can be waited on.
    timing.room_from = WriteTiming::Clock::now();
    const bool room = await_pending_room(lock);
    timing.room_to = WriteTiming::Clock::now();
    if (!room) {
        for (size_t i = 0; i < n; ++i) {
            if (s.state[i] == WriteState::Admitted) {
                outcomes[i].status = OB_ERR_FULL;
                s.state[i] = WriteState::Final;
            }
        }
        return;
    }

    // 3. Number each write and assemble its WAL record - in the order and with the numbers a
    //    single write would have got, because this is the order the writes arrived in and the
    //    lock has not been released since. A write that replaces its side gets its removals
    //    first, so that what is numbered and logged is an ordinary update (#233, MREPLACE).
    s.records.clear();
    s.write_of.clear();
    try {
        const size_t removed = plan_side_replacements(
            writes, s, [this](const std::string& key, uint8_t side) -> const SoASide* {
                const auto it = buffers_.find(key);
                if (it == buffers_.end() || !it->second.buffer) return nullptr;
                return side == SIDE_BID ? &it->second.buffer->bid : &it->second.buffer->ask;
            });
        if (removed != 0) {
            registry_.increment_counter("ob_replace_side_removed_levels_total", removed);
        }
        for (size_t i = 0; i < n; ++i) {
            if (s.state[i] != WriteState::Admitted) continue;
            DeltaUpdate& delta = s.deltas[i];

            const HLCTimestamp* hlc = nullptr;
            if (multi_master) {
                // Each write its own tick, in order: the HLC a single write got.
                s.hlcs[i] = hlc_->tick_local();
                OB_LOG_DEBUG("engine", "apply_delta_mm: sym=%s exch=%s hlc={%lu,%u,%u}",
                             delta.symbol, delta.exchange,
                             static_cast<unsigned long>(s.hlcs[i].physical_ns),
                             s.hlcs[i].logical, s.hlcs[i].node_id);
                hlc = &s.hlcs[i];
            }

            // Assign the sequence number for this node's stream, then log before any state
            // mutation (Requirement 8.1). No fsync here - group commit via flush_loop() or
            // close(), or per run under `every`. Origin 0 outside multi-master; a record streamed
            // from a primary arrives here with the primary's number already set and keeps it.
            // Each node numbers only its own stream, which is what makes (origin, sequence)
            // comparable across a cluster (Requirement 2.1, 2.2).
            const bool gap = observe_sequence(delta, mm_config_.node_id, s.keys[i]);
            s.records.push_back(WalDelta{&delta, s.levels[i], hlc,
                                         multi_master ? mm_config_.node_id : uint16_t{0}, gap});
            s.write_of.push_back(i);
            s.state[i] = WriteState::InWal;
        }
        s.wal.resize(s.records.size());
    } catch (const std::exception& e) {
        abandon(e);
        return;
    }

    // 4. The WAL: one write() per run. Nothing below runs for a record it did not write.
    try {
        timing.wal_from = WriteTiming::Clock::now();
        (void)wal_.append_batch(s.records, s.wal);
        timing.wal_to = WriteTiming::Clock::now();
    } catch (const std::exception& e) {
        abandon(e);
        return;
    }

    // 5. What a written record does, in WAL order. Per record in its own try, because each of
    //    these writes was a call of its own: one that threw was answered with it, and the next
    //    one ran.
    for (size_t k = 0; k < s.records.size(); ++k) {
        const size_t i = s.write_of[k];
        s.state[i] = WriteState::Final;
        if (!s.wal[k].error.empty()) {
            outcomes[i].error = s.wal[k].error;
            continue;
        }
        try {
            if (multi_master) {
                note_local_hlcs(s.deltas[i], s.levels[i], s.hlcs[i]);
            } else if (repl_mgr_) {
                // Within the same lock, to keep the replicas in WAL order (Requirement 1.2).
                broadcast_to_replicas(s.deltas[i], s.levels[i], s.wal[k].position);
            }
            outcomes[i].status = apply_in_memory(s.keys[i], s.deltas[i], s.levels[i]);
        } catch (const std::exception& e) {
            // The record is in the WAL, as it was when a single write threw here.
            outcomes[i].error = e.what();
            s.wal[k].error = e.what();   // and the peers are not told of it, as they were not
        }
    }

    // Update gauge: pending rows after enqueue. Once per batch: it is a gauge, and a reader
    // sampling it inside the batch could only ever have seen it under this lock anyway.
    registry_.set_gauge("ob_pending_rows", static_cast<int64_t>(queued_rows()));

    // Admission (#190 step 5): how long this batch's writer waits before it goes on, reserved here
    // and waited out below without the lock - after the writes are in the WAL and queued, so what
    // waits is the writer's next batch, not these rows. Nothing while the device keeps up.
    uint64_t rows_written = 0;
    for (size_t k = 0; k < s.records.size(); ++k) {
        if (s.wal[k].error.empty()) rows_written += s.deltas[s.write_of[k]].n_levels;
    }
    const auto admission_wait = admission_.admit(rows_written);
    if (admission_wait > AdmissionController::Clock::duration::zero()) {
        registry_.increment_counter("ob_writer_admission_delays_total");
        registry_.increment_counter(
            "ob_writer_admission_delay_us_total",
            static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(admission_wait).count()));
    }
    const auto wait_for_admission = [&] {
        if (admission_wait > AdmissionController::Clock::duration::zero()) {
            std::this_thread::sleep_for(admission_wait);
        }
    };

    if (!multi_master) {
        if (admission_wait > AdmissionController::Clock::duration::zero()) {
            timing.released = WriteTiming::Clock::now();
            lock.unlock();
            wait_for_admission();
        }
        return;
    }

    // 6. Broadcast to peers - with mtx_ released, in the order of the writes.
    //
    // This is the last step, and the unlock is the point of it rather than tidiness.
    // `broadcast_local()` takes MultiMasterManager's mutex, and the io loop holds that mutex
    // across the whole peer-fd branch - including `apply_remote_delta()`, which takes this one.
    // Holding mtx_ here made the two orders opposite: a client write going Engine -> MM against a
    // received delta going MM -> Engine. ThreadSanitizer reports that cycle within seconds of a
    // three-node cluster doing both, which is what every multi-master node does (#80).
    //
    // The cost of moving it out is that two concurrent writers can now reach the wire in an order
    // that differs from their WAL order. That is already the normal case for a receiver: catch-up
    // over-delivers and delivers out of order on purpose, records above the frontier are held
    // rather than rejected, and conflicts are resolved by HLC rather than by arrival. Nothing on
    // the receiving side reads arrival order as meaning anything.
    timing.released = WriteTiming::Clock::now();
    lock.unlock();
    if (!mm_mgr_) {
        wait_for_admission();
        return;
    }
    for (size_t k = 0; k < s.records.size(); ++k) {
        if (!s.wal[k].error.empty()) continue;
        const size_t i = s.write_of[k];
        try {
            broadcast_to_peers(s.deltas[i], s.levels[i], s.hlcs[i]);
        } catch (const std::exception& e) {
            // Applied and not sent: answered with what was thrown, as a single write was.
            outcomes[i].error = e.what();
        }
    }
    // After the peers are told, so that pacing a writer never delays what its rows owe the mesh.
    wait_for_admission();
}

void Engine::broadcast_to_replicas(const DeltaUpdate& delta, const Level* levels,
                                   WalPosition at) {
    const size_t levels_bytes = delta.n_levels * sizeof(Level);
    const size_t payload_len  = sizeof(DeltaUpdate) + levels_bytes;

    alignas(8) uint8_t payload[sizeof(DeltaUpdate) + MAX_LEVELS * sizeof(Level)];
    std::memcpy(payload, &delta, sizeof(DeltaUpdate));
    if (levels_bytes > 0) {
        std::memcpy(payload + sizeof(DeltaUpdate), levels, levels_bytes);
    }

    WALRecord hdr{};
    hdr.sequence_number = delta.sequence_number;
    hdr.timestamp_ns    = delta.timestamp_ns;
    hdr.checksum        = crc32c(payload, payload_len);
    hdr.payload_len     = static_cast<uint16_t>(payload_len);
    hdr.record_type     = WAL_RECORD_DELTA;
    hdr._pad            = 0;

    // The position comes from the append that wrote this record rather than from the WAL's
    // current position: that append may have rotated, in which case the current position is in
    // the next file while this record is at the end of the previous one (#98).
    repl_mgr_->broadcast(hdr, payload, payload_len, at);
}

ob_status_t Engine::apply_in_memory(const std::string& key, const DeltaUpdate& delta,
                                    const Level* levels) {
    // Apply to SoA buffer using seqlock writer protocol.
    LiveBook& book = get_or_create_book(key, delta.symbol, delta.exchange);
    bool gap_detected = false;   // unused: gaps are decided per origin in observe_sequence()
    const ob_status_t status = ob::apply_delta(*book.buffer, delta, levels, gap_detected);

    // Enqueue SnapshotRows for background columnar flush + collect them for subscribers.
    //
    // The notification used to happen inside this loop, once per level. That made a 1000-level
    // MINSERT a thousand calls into the subscription list, so once that list needed a lock it would
    // have been a thousand acquisitions on the write path. It is now one call per delta.
    //
    // `has_subscribers()` is one relaxed atomic read and it is checked first because zero
    // subscriptions is the case in every deployment that does not use them: nothing below runs and
    // no lock is taken. It may read high for a moment and never low, so a row is never dropped.
    //
    // A row carries its pair's name by pointer (#270), found once per update - the book's, compared
    // and not hashed, unless another pair shares the book's key.
    const size_t rows_before = pending_rows_.size();
    const RowName& name = row_names_.of(delta.symbol, delta.exchange, book.name);
    for (uint16_t i = 0; i < delta.n_levels; ++i) {
        queue_row(name, delta, i, levels[i], /*own=*/true);
    }

    // Notify streaming subscribers synchronously (within 1 µs budget, Requirement 10.9).
    //
    // The batch is copied out of `pending_rows_` here rather than collected in the loop above, and
    // that shape was arrived at through a measured 76% regression. The first version declared
    // `SnapshotRow subscriber_rows[MAX_LEVELS]` in this function and filled it only when something
    // was subscribed — but the *declaration* is unconditional, and `SnapshotRow` is not trivially
    // default constructible: the `{}` on its three padding members gives it a real default
    // constructor. So every apply_delta ran a thousand of them and touched 48 KB of stack whether
    // anyone was subscribed or not. Measured on i3-7100U, Release, BM_IngestionThroughput:
    // 2559 ns/op before, 4511 ns/op after, 6/6 interleaved rounds.
    //
    // Now nothing is constructed unless there is a subscriber, and the cost of the copy belongs to
    // whoever asked for the stream.
    if (query_engine_->has_subscribers() && pending_rows_.size() > rows_before) {
        std::vector<SnapshotRow> batch;
        batch.reserve(pending_rows_.size() - rows_before);
        pending_rows_.for_each_last(pending_rows_.size() - rows_before,
                                    [&](const PendingRow& pr) { batch.push_back(pr.row); });
        query_engine_->notify_subscribers(delta.symbol, delta.exchange, batch);
    }
    return status;
}

void Engine::note_local_hlcs(const DeltaUpdate& delta, const Level* levels,
                             const HLCTimestamp& hlc) {
    auto& resolver = const_cast<ConflictResolver&>(mm_mgr_->conflict_resolver());
    for (uint16_t i = 0; i < delta.n_levels; ++i) {
        ConflictKey ck{delta.symbol, delta.exchange, delta.side, levels[i].price};
        resolver.update_hlc(ck, hlc, mm_config_.node_id);
    }
}

void Engine::broadcast_to_peers(const DeltaUpdate& delta, const Level* levels,
                                const HLCTimestamp& hlc) {
    const size_t levels_bytes = delta.n_levels * sizeof(Level);
    const size_t payload_len  = sizeof(DeltaUpdate) + levels_bytes;

    alignas(8) uint8_t payload[sizeof(DeltaUpdate) + MAX_LEVELS * sizeof(Level)];
    std::memcpy(payload, &delta, sizeof(DeltaUpdate));
    if (levels_bytes > 0) {
        std::memcpy(payload + sizeof(DeltaUpdate), levels, levels_bytes);
    }

    WALRecordV2 hdr{};
    hdr.sequence_number = delta.sequence_number;
    hdr.timestamp_ns    = delta.timestamp_ns;
    hdr.checksum        = crc32c(payload, payload_len);
    hdr.payload_len     = static_cast<uint16_t>(payload_len);
    hdr.record_type     = WAL_RECORD_DELTA;
    hdr.version         = 1;
    hdr.origin_node_id  = mm_config_.node_id;
    hlc.serialize(hdr.hlc_data);

    mm_mgr_->broadcast_local(hdr, payload, payload_len);
}

ob_status_t Engine::apply_remote_delta(const DeltaUpdate& delta_in, const Level* levels,
                                       uint16_t origin_node_id,
                                       const HLCTimestamp& remote_hlc) {
    // Only MultiMasterManager calls this, and it exists only in multi-master mode — but this
    // is a public method on a library type, and hlc_ / mm_mgr_ below are null without it.
    // Answering an error beats taking the process down.
    if (!hlc_ || !mm_mgr_) {
        OB_LOG_ERROR("engine",
                     "apply_remote_delta called with multi-master disabled: origin=%u sym=%s.%s",
                     static_cast<unsigned>(origin_node_id), delta_in.symbol, delta_in.exchange);
        return OB_ERR_INVALID_ARG;
    }

    DeltaUpdate delta = delta_in;   // see apply_delta() for why this is copied

    if (dotted_exchange({delta.exchange, strnlen(delta.exchange, sizeof(delta.exchange))})) {
        OB_LOG_ERROR("engine", "Refusing a record from origin %u: %s",
                     static_cast<unsigned>(origin_node_id), kDottedExchange);
        return OB_ERR_INVALID_ARG;
    }

    // Determine if this record originated from self (for WAL write decision).
    bool from_self = (origin_node_id == mm_config_.node_id);

    std::unique_lock<std::mutex> lock(mtx_);

    const std::string symbol_key = std::string(delta.symbol) + "." + delta.exchange;

    // Drop what we already applied, before the WAL append and before any state changes.
    // Catch-up over-delivers on purpose — it would rather send a record twice than lose it —
    // and storage is append-only, so applying a duplicate appends its rows a second time.
    // Measured without this check: four outage cycles turned 9 written rows into 25 stored
    // ones, trading #61's data loss for #26's duplicates.
    if (delta.sequence_number != 0 &&
        seq_tracker_.has_seen(symbol_key, origin_node_id, delta.sequence_number)) {
        OB_LOG_DEBUG("engine",
                     "Dropping duplicate remote record: sym=%s origin=%u seq=%llu",
                     symbol_key.c_str(), static_cast<unsigned>(origin_node_id),
                     static_cast<unsigned long long>(delta.sequence_number));
        registry_.increment_counter("ob_mm_duplicates_dropped");
        return OB_OK;
    }

    // The peer's number stays the peer's number: stamp_sequence() only assigns when the
    // record carries 0, which happens if the peer predates sequence numbering.
    stamp_sequence(delta, origin_node_id, symbol_key);

    OB_LOG_DEBUG("engine", "apply_remote_delta: origin=%u sym=%s exch=%s remote_hlc={%lu,%u,%u}",
                 origin_node_id, delta.symbol, delta.exchange,
                 static_cast<unsigned long>(remote_hlc.physical_ns),
                 remote_hlc.logical, remote_hlc.node_id);

    // 2. Merge remote HLC into local clock.
    hlc_->tick_receive(remote_hlc);

    // Update HLC drift metric.
    registry_.set_gauge("ob_mm_hlc_drift_ns", hlc_->max_drift_ns());
    // A delta rather than the total, because the registry's counters accumulate. Published from
    // the same place as the gauge beside it: this is the remote-record path, and an excursion that
    // matters starts with a remote timestamp.
    publish_counter_delta("ob_mm_hlc_drift_excursions_total", hlc_->drift_excursions(),
                          published_drift_excursions_);

    // 3. Per-level conflict resolution.
    auto& resolver = const_cast<ConflictResolver&>(mm_mgr_->conflict_resolver());

    // Build a list of levels that should be applied (not rejected by conflict resolution).
    std::vector<uint16_t> winning_levels;
    winning_levels.reserve(delta.n_levels);

    for (uint16_t i = 0; i < delta.n_levels; ++i) {
        ConflictKey ck{delta.symbol, delta.exchange, delta.side, levels[i].price};
        ConflictResolution result = resolver.resolve(ck, remote_hlc, origin_node_id);

        if (result == ConflictResolution::REJECT_STALE) {
            // The origin that wrote the level last, with an update not newer than that: a late copy,
            // not a conflict (#182).
            OB_LOG_DEBUG("engine", "Stale update skipped for %s/%s/%d/%ld from origin %u",
                         delta.symbol, delta.exchange, delta.side,
                         static_cast<long>(levels[i].price), static_cast<unsigned>(origin_node_id));
            continue;
        }

        if (result == ConflictResolution::REJECT_REMOTE) {
            OB_LOG_DEBUG("engine", "Conflict resolved: local_wins for %s/%s/%d/%ld",
                         delta.symbol, delta.exchange, delta.side,
                         static_cast<long>(levels[i].price));
            registry_.increment_counter("ob_mm_conflicts_total");
            continue;  // Skip this level — local is newer.
        }

        if (result == ConflictResolution::APPLY_REMOTE) {
            OB_LOG_DEBUG("engine", "Conflict resolved: remote_wins for %s/%s/%d/%ld",
                         delta.symbol, delta.exchange, delta.side,
                         static_cast<long>(levels[i].price));
            registry_.increment_counter("ob_mm_conflicts_total");
        }

        // NO_CONFLICT or APPLY_REMOTE → apply this level.
        resolver.update_hlc(ck, remote_hlc, origin_node_id);
        winning_levels.push_back(i);
    }

    // 4. Apply winning levels to SoA buffer.
    if (!winning_levels.empty()) {
        LiveBook& book = get_or_create_book(symbol_key, delta.symbol, delta.exchange);
        SoABuffer& buf = *book.buffer;

        // Build a filtered DeltaUpdate + Level array for winning levels only.
        if (winning_levels.size() == static_cast<size_t>(delta.n_levels)) {
            // All levels won — apply directly.
            bool gap_detected = false;
            ob::apply_delta(buf, delta, levels, gap_detected);
            if (gap_detected) {
                wal_.append_gap(delta.sequence_number, delta.timestamp_ns);
            }
        } else {
            // Partial apply: build a new DeltaUpdate with only winning levels.
            DeltaUpdate filtered = delta;
            filtered.n_levels = static_cast<uint16_t>(winning_levels.size());

            Level filtered_levels[MAX_LEVELS];
            for (size_t j = 0; j < winning_levels.size(); ++j) {
                filtered_levels[j] = levels[winning_levels[j]];
            }

            bool gap_detected = false;
            ob::apply_delta(buf, filtered, filtered_levels, gap_detected);
            if (gap_detected) {
                wal_.append_gap(delta.sequence_number, delta.timestamp_ns);
            }
        }

        // Enqueue for columnar flush, and collect the same rows for subscribers.
        //
        // This is the call site the whole synchronisation exists for: it runs on
        // `MultiMasterManager::io_loop`, not on the server's epoll loop, so an embedded consumer
        // that subscribed from another thread is notified from here. That is what made the
        // unsynchronised subscription list a live race rather than a latent one.
        const size_t rows_before = pending_rows_.size();
        const RowName& name = row_names_.of(delta.symbol, delta.exchange, book.name);
        for (uint16_t idx : winning_levels) {
            queue_row(name, delta, idx, levels[idx], /*own=*/false);
        }

        if (query_engine_->has_subscribers() && pending_rows_.size() > rows_before) {
            std::vector<SnapshotRow> batch;
            batch.reserve(pending_rows_.size() - rows_before);
            pending_rows_.for_each_last(pending_rows_.size() - rows_before,
                                        [&](const PendingRow& pr) { batch.push_back(pr.row); });
            query_engine_->notify_subscribers(delta.symbol, delta.exchange, batch);
        }
    }

    // 5. Write to WAL with original origin (preserve WAL_Origin for anti-entropy).
    // Skip WAL write for records that originated from self (they're already in our WAL).
    if (!from_self) {
        wal_.append_with_origin(delta, levels, origin_node_id, remote_hlc);
    }

    // 6. Do NOT broadcast further (single-hop propagation in full-mesh).

    registry_.set_gauge("ob_pending_rows", static_cast<int64_t>(queued_rows()));

    return OB_OK;
}

std::string Engine::execute(std::string_view sql, RowCallback cb) {
    return query_engine_->execute(sql, std::move(cb));
}

std::string Engine::execute(std::string_view sql, RowCallback cb, QueryShape& shape) {
    return query_engine_->execute(sql, std::move(cb), shape);
}

std::string Engine::execute(std::string_view sql, RowCallback cb, QueryShape& shape,
                            RowAnswer* rows, ReadGate* gate) {
    return query_engine_->execute(sql, std::move(cb), shape, rows, gate);
}

std::string Engine::read_book(const std::string& symbol, const std::string& exchange,
                              uint32_t depth, RowCallback cb) {
    return query_engine_->read_book(symbol, exchange, depth, std::move(cb));
}

std::string Engine::parse(std::string_view sql, QueryAST& out) {
    return query_engine_->parse(sql, out);
}

std::string Engine::format(const QueryAST& ast) {
    return query_engine_->format(ast);
}

uint64_t Engine::subscribe(std::string_view sql, RowCallback cb) {
    const uint64_t id = query_engine_->subscribe(sql, std::move(cb));
    // A write applies and notifies under `mtx_`, and asks whether anyone is subscribed with a
    // relaxed load, which nothing orders after the registration above. Taking `mtx_` once, after
    // it, puts every write on one side of this call (#239): a write that takes the lock after this
    // sees the subscription, and one that released it before is held by any read made after this
    // returns. A client that subscribes and then takes the book misses nothing in between.
    { std::lock_guard<std::mutex> in_force(mtx_); }
    OB_LOG_DEBUG("engine", "Subscription %llu in force for every write from here",
                 static_cast<unsigned long long>(id));
    return id;
}

uint64_t Engine::subscribe_batch(std::string_view sql, BatchCallback cb) {
    const uint64_t id = query_engine_->subscribe_batch(sql, std::move(cb));
    // In force for every write after this returns, as subscribe()'s is (#239).
    { std::lock_guard<std::mutex> in_force(mtx_); }
    OB_LOG_DEBUG("engine", "Subscription %llu in force for every write from here, a write at a time",
                 static_cast<unsigned long long>(id));
    return id;
}

void Engine::unsubscribe(uint64_t id) {
    query_engine_->unsubscribe(id);
}

Engine::Stats Engine::stats() {
    // Ask multi-master first, before taking mtx_.
    //
    // `peer_states()` and `connected_peer_count()` take MultiMasterManager's mutex, and the io
    // loop holds that one across `apply_remote_delta()`, which takes this one — the cycle #80 is
    // about. STATUS and every /metrics scrape come through here, so this was the second way into
    // it after the write path. Collected into locals, then copied in below.
    std::vector<PeerConnection> mm_peers;
    size_t   mm_connected  = 0;
    uint64_t mm_conflicts  = 0;
    uint64_t mm_ae_runs    = 0;
    uint64_t mm_ae_repairs = 0;
    bool     mm_ae_present = false;
    if (mm_config_.enabled && mm_mgr_) {
        mm_peers      = mm_mgr_->peer_states();
        mm_connected  = mm_mgr_->connected_peer_count();
        mm_conflicts  = mm_mgr_->conflict_resolver().total_conflicts();
        if (auto* ae = mm_mgr_->anti_entropy()) {
            mm_ae_present = true;
            mm_ae_runs    = ae->total_runs();
            mm_ae_repairs = ae->total_repairs();
        }
    }

    const auto joining = joining_stream();

    std::unique_lock<std::mutex> lock(mtx_);
    Stats s{};
    s.pending_rows      = queued_rows();   // with what a flush tick is syncing (stage 5 of #151)
    // Through the pair even though `mtx_` is held and formally it need not be: two ways of reading
    // the same thing are two ways of which one eventually stops being correct, and nobody notices
    // because both give the same number today.
    const WalPosition wal_pos = wal_.current_position();
    s.wal_file_index    = wal_pos.file_index;
    s.segment_count     = combined_store_.segment_count();
    s.symbol_count      = buffers_.size();
    s.flush_interval_ns = flush_interval_ns_;

    // Replication (primary): populate per-replica metrics (Requirements 5.1, 5.2).
    if (repl_mgr_) {
        for (const auto& r : repl_mgr_->replica_states()) {
            Stats::ReplicaMetrics rm;
            rm.address          = r.address;
            rm.confirmed_file   = r.confirmed_file;
            rm.confirmed_offset = r.confirmed_offset;
            // Through the WAL, because only the WAL knows how big the files in between are.
            // The subtraction this replaces ignored the file index, and `rotate()` resets the
            // current offset — so a replica more than a file behind read as zero bytes behind,
            // which is the case an operator most needs the number for (#123).
            const std::optional<uint64_t> behind =
                wal_.bytes_since(WalPosition{r.confirmed_file,
                                             static_cast<uint32_t>(r.confirmed_offset)});
            rm.lag_bytes        = behind.value_or(0);
            rm.lag_known        = behind.has_value();
            s.replicas.push_back(std::move(rm));
        }
    }

    // Replication (replica): populate client state (Requirement 5.3).
    if (repl_client_) {
        auto st = repl_client_->state();
        s.is_replica             = true;
        s.repl_confirmed_file    = st.confirmed_file;
        s.repl_confirmed_offset  = st.confirmed_offset;
        s.repl_records_replayed  = st.records_replayed;
        s.repl_connected         = st.connected;
        s.bootstrapping          = st.bootstrapping;
        s.snapshot_bytes_received = st.snapshot_bytes_received;
        s.snapshot_bytes_total   = st.snapshot_bytes_total;
    }

    // Joining (#215): from the record itself, so STATUS says what the failover monitor reads. Read
    // at the top of this function, before `mtx_`: a file is no work to do under the lock every
    // writer takes.
    if (joining) {
        s.joining           = true;
        s.joining_stream_id = joining->stream_id;
        s.joining_since_ns  = joining->since_ns;
        s.joining_reason    = joining->reason;
    }

    // Snapshot transfer active on primary.
    if (repl_mgr_) {
        s.snapshot_active = repl_mgr_->snapshot_active();
    }

    // Failover state.
    s.node_role = node_role_.load(std::memory_order_relaxed);
    s.current_epoch = current_epoch_.load(std::memory_order_relaxed);
    if (failover_mgr_) {
        s.primary_address = failover_mgr_->primary_address();
        s.lease_ttl_remaining = failover_mgr_->lease_ttl_remaining();
    }

    // TTL / data retention metrics.
    s.ttl_hours            = ttl_config_.ttl_hours;
    s.ttl_segments_deleted = ttl_segments_deleted_.load(std::memory_order_relaxed);
    s.ttl_bytes_reclaimed  = ttl_bytes_reclaimed_.load(std::memory_order_relaxed);

    // Flush integrity.
    s.segment_merge_refused = segment_merge_refused_.load(std::memory_order_relaxed);

    // Sharding metrics: populated when ShardCoordinator is available (Task 8).
    // shard_id, shard_status, shard_symbols_count, shard_map_version,
    // migration_in_progress, migration_symbol, migration_target_shard,
    // migration_progress_pct, and shard_routing_errors are left at defaults
    // until ShardCoordinator integration.

    // Multi-master metrics.
    if (mm_config_.enabled) {
        s.mm_node_id = mm_config_.node_id;
        if (mm_mgr_) {
            s.mm_peer_count      = mm_peers.size();
            s.mm_connected_peers = mm_connected;
            s.mm_conflicts_total = mm_conflicts;
            // Only when the scheduler exists. Zero here would otherwise mean "no scheduler",
            // which is not the same statement as "it ran and found nothing" — the distinction
            // that made an earlier crash invisible.
            if (mm_ae_present) {
                s.mm_anti_entropy_runs    = mm_ae_runs;
                s.mm_anti_entropy_repairs = mm_ae_repairs;
            }
        }
        if (hlc_) {
            auto cur = hlc_->current();
            s.mm_hlc_physical_ns = cur.physical_ns;
            s.mm_hlc_logical = cur.logical;
            s.mm_hlc_drift_ns = hlc_->max_drift_ns();
        }
        // No per-peer byte lag here, and that is #118 rather than an omission. A mesh peer's
        // `confirmed_offset` is a position in its **own** WAL, written once in
        // `process_handshake()` and never updated - the header that declares those fields says so
        // and says that comparing them with ours was #61. Subtracting it from our offset produced
        // our own WAL size, measured to the byte on a converged mesh.
        //
        // The identical expression for a *replica* survives a few lines above, because a replica
        // streams our WAL and acknowledges into that field on every ACK. Same arithmetic, one of
        // them meaningful: a difference of positions is a lag only when both index the same log
        // **and** the subtrahend is kept current.
    }

    return s;
}

// ── Snapshot operations ───────────────────────────────────────────────────────

SnapshotManifest Engine::create_snapshot() {
    return create_snapshot_with_sequence_state().manifest;
}

Engine::SnapshotWithSequenceState Engine::create_snapshot_with_sequence_state(
        SnapshotChecksums checksums) {
    const auto t_start = std::chrono::steady_clock::now();
    const bool checksum = checksums == SnapshotChecksums::Compute;

    SnapshotWithSequenceState out;
    SnapshotManifest& manifest = out.manifest;
    // Before the flush, so no merge or sweep moves a file between it and the walk below, and held by
    // whoever sends this until the transfer ends (#165 part 2b).
    out.pin = pin_segment_files();
    // Inputs merged segments replaced whose files wait for a query still reading them: on the disk,
    // and not a replica's to hold beside the segment that holds their rows. Read under flush_mtx_
    // below; with the pin held no step changes them after that.
    std::unordered_set<std::string> replaced;

    // Phase 1: flush + capture. Two short holds of the engine's lock with the seals written between
    // them, without it, as FLUSH writes its own (#34). Measured before: a backup's cut held every
    // writer 2.43 s on the development machine, the seals of everything waiting written under the
    // lock after a WAL sync. Nothing drains while flush_mtx_ is held, so the blocks sealed below hold
    // exactly the rows the first hold drained - every row up to the position it captured, and no
    // other - and the vector it exported describes them.
    double sync_ms = 0.0, seals_ms = 0.0;
    std::function<void()> between_hook;
    std::unordered_set<std::string> cut_dirs;   // the segment directories of the cut (#282)
    {
        // flush_mtx_ before mtx_: this path writes segments, so it must not run
        // alongside flush_loop() or a client FLUSH.
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);
        // The rows waiting and the WAL's sync, as FLUSH and the tick take theirs (#190): under the lock
        // the ticket, the rows, the position and the sequence state - one hold, so the manifest's
        // position, the vector and the rows are of one moment; the fsync without it. Thrown on a
        // failed sync, as it was: a snapshot means "everything up to here is on the disk", and this
        // is the call that establishes it. The async worker turns the exception into a failed
        // snapshot, which is a peer that retries - where a snapshot taken anyway would be a peer
        // bootstrapping from a premise nobody checked.
        const auto t_taking = std::chrono::steady_clock::now();
        WalPosition covered{};
        PendingQueue::Batch batch = take_pending_synced(
            "a snapshot's cut", "Engine: WAL sync failed while taking a snapshot", covered, [&] {
                const auto t_locked = std::chrono::steady_clock::now();
                // One position, the ticket's: every row taken has its record before it, and a
                // manifest is what a joining peer catches up from, so a pair assembled from two
                // moments points it at a position that never existed.
                const WalPosition manifest_pos = wal_.current_position();
                manifest.wal_file_index  = manifest_pos.file_index;
                manifest.wal_byte_offset = manifest_pos.offset;
                for (const std::string& dir : replaced_input_dirs()) {
                    replaced.insert(fs::path(dir).lexically_normal().string());
                }
                // And the sequence state, in the same critical section. See the header for why the
                // boundary has to be exactly here and not a line later.
                out.vector = seq_tracker_.export_vector(kMaxPersistedVectorEntries, out.vector_truncated);
                out.held   = seq_tracker_.export_held(kMaxPersistedHeldRanges, out.held_truncated);
                out.locked_ms = std::chrono::duration<double, std::milli>(
                                    std::chrono::steady_clock::now() - t_locked).count();
            });
        sync_ms = std::chrono::duration<double, std::milli>(
                      std::chrono::steady_clock::now() - t_taking).count();
        drain_batch(batch, covered, /*mtx_held=*/false);

        // Every store's blocks, since #165 part 2a: a snapshot is what is on the disk, and a row in
        // a block is not yet. Written without the engine's lock, as the tick and FLUSH write theirs;
        // thrown like the sync above, for the same reason. The returned metas must be merged, not
        // dropped: SELECT reads combined_store_ only, so a snapshot that flushed rows without merging
        // them made the rows it had just persisted disappear from every query until the next
        // open_existing().
        const auto t_seals = std::chrono::steady_clock::now();
        std::vector<Seal> seals = choose_seals(/*seal_all=*/true, nullptr, kNoRowLimit);
        const std::exception_ptr failure = write_seals(seals);
        seals_ms = std::chrono::duration<double, std::milli>(
                       std::chrono::steady_clock::now() - t_seals).count();
        {
            std::unique_lock<std::mutex> lock(mtx_);
            const auto t_merge = std::chrono::steady_clock::now();
            segment_merge_refused_.fetch_add(merge_seals_locked(seals), std::memory_order_relaxed);
            out.locked_ms += std::chrono::duration<double, std::milli>(
                                 std::chrono::steady_clock::now() - t_merge).count();
        }
        if (failure) std::rethrow_exception(failure);
        // The segments of this cut (#282): what the index holds now, still under flush_mtx_ - every row
        // up to its position, and none after it, since nothing drains while flush_mtx_ is held. The pin
        // keeps a merge and retention from moving them; it does not keep a FLUSH or a tick from sealing
        // rows written after the cut into a new segment while the walk below runs, and the walk took any
        // segment it found: a replica held that segment's rows from the snapshot and again from the
        // stream that starts at the cut's position (CI's battery under ThreadSanitizer on PR #329).
        for (const SegmentMeta& m : combined_store_.index()) {
            cut_dirs.insert(fs::path(m.dir_path).lexically_normal().string());
        }
        between_hook = between_snapshot_cut_and_walk_for_test_;
    }
    if (between_hook) between_hook();

    // Phase 2: enumerate files and compute CRC32C (lock-free, read-only).
    //
    // One buffer for every file, reused. The previous version allocated a `std::vector` the size of
    // each file and read the whole thing in: 184 allocations for the store this was measured on,
    // and for a hundred-megabyte segment a hundred-megabyte transient allocation on whichever
    // thread asked — which for multi-master is `io_loop()`. Measured cost of this path after #81
    // made the checksum twenty times faster: 8.3 ms for 2.37 MB, so ~45 µs per file, which is what
    // an open, an allocation and a read cost when repeated once per entry (#79).
    std::vector<uint8_t> read_buf(kSnapshotReadChunk);

    // The wall clock: a creation time a reader can put a date on. It read `steady_clock` - a count
    // from this machine's boot, which no reader can - until #163 swept for that shape.
    manifest.created_at_ns = wall_clock_ns();

    size_t total_bytes = 0;
    size_t total_rows = 0;
    size_t after_the_cut = 0;

    // Walk the data directory for segment files.
    if (fs::exists(base_dir_)) {
        for (auto it = fs::recursive_directory_iterator(base_dir_);
             it != fs::recursive_directory_iterator(); ++it) {
            const auto& entry = *it;
            // A merge's working directory holds no segment until a rename publishes it, and a
            // replaced input is a segment whose rows a merged one holds (#165 part 2b): a replica
            // would remove the first after carrying it over the wire, and a replica of an older
            // build would hold the second's rows twice.
            if (entry.is_directory()) {
                if ((it.depth() >= ColumnarStore::kSegmentDepth &&
                     ColumnarStore::is_compacting_dir(entry.path().filename().string())) ||
                    (!replaced.empty() &&
                     replaced.count(entry.path().lexically_normal().string()) != 0)) {
                    it.disable_recursion_pending();
                } else if (it.depth() == ColumnarStore::kSegmentDepth &&
                           cut_dirs.count(entry.path().lexically_normal().string()) == 0) {
                    // A segment sealed after the cut (#282): its rows come after the position the
                    // manifest names, and whoever catches up from there is sent them again.
                    it.disable_recursion_pending();
                    ++after_the_cut;
                }
                continue;
            }
            if (!entry.is_regular_file()) continue;

            const auto& path = entry.path();
            const auto filename = path.filename().string();

            // Include every file of a segment, in either format.
            //
            // Matched by what a segment's files are rather than by an allowlist of
            // names: the allowlist version silently dropped side.col, level.col and
            // seq.col when they were added, and matching `*.col` alone then left out
            // segment format 3's columns.v3 - both shipped replicas segments the reader
            // rejects as incomplete. is_segment_file() is the one place to change.
            if (!is_segment_file(filename)) {
                continue;
            }

            // Skip WAL files and snapshot manifests.
            if (filename.find("wal_") == 0 || filename == "snapshot_manifest.json") {
                continue;
            }

            // Relative path from base_dir_, by stripping the prefix rather than asking
            // fs::relative().
            //
            // Measured at 21 µs per call, ~3.9 ms across the 184 files of the store this was
            // profiled on — about half of what the whole snapshot cost after #81. libstdc++
            // implements fs::relative() through weakly_canonical(), which resolves every path
            // component against the filesystem, for both arguments, on every call. The prefix
            // strip measures inside the noise of the bare directory walk.
            //
            // Sound because `path` comes from recursive_directory_iterator(base_dir_), so it
            // always begins with base_dir_ — but checked rather than assumed, with the slow
            // correct answer as the fallback if it ever does not.
            const std::string full = path.string();
            std::string rel;
            if (full.size() > base_dir_.size() + 1 &&
                full.compare(0, base_dir_.size(), base_dir_) == 0 &&
                full[base_dir_.size()] == '/') {
                rel = full.substr(base_dir_.size() + 1);
            } else {
                rel = fs::relative(path, base_dir_).string();
            }
            auto file_size = static_cast<size_t>(entry.file_size());

            // Compute CRC32C by folding chunks, so nothing the size of the file is allocated. Not at
            // all for a caller that reads the files itself (#34): it gets the list and the sizes.
            uint32_t crc = 0;
            if (checksum) {
                const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
                if (fd < 0) {
                    // Previously this left crc at 0 and said nothing, so a manifest could describe
                    // a file it had failed to read and the receiver would reject it on checksum
                    // with no clue where the fault was.
                    OB_LOG_ERROR("engine", "Snapshot: cannot read '%s': %s",
                                 rel.c_str(), std::strerror(errno));
                } else {
                    uint32_t running = crc32c_init;
                    size_t   total_read = 0;
                    for (;;) {
                        const ssize_t n = ::read(fd, read_buf.data(), read_buf.size());
                        if (n < 0) {
                            if (errno == EINTR) continue;
                            OB_LOG_ERROR("engine", "Snapshot: read failed on '%s': %s",
                                         rel.c_str(), std::strerror(errno));
                            total_read = 0;          // force the mismatch check below to fire
                            break;
                        }
                        if (n == 0) break;           // EOF
                        running = crc32c_update(running, read_buf.data(),
                                                static_cast<size_t>(n));
                        total_read += static_cast<size_t>(n);
                    }
                    ::close(fd);

                    if (total_read != file_size) {
                        // A file that grew or shrank between the directory walk and the read, or a
                        // read that failed part-way. Either way the size in the manifest and the
                        // checksum would describe different content.
                        OB_LOG_ERROR("engine",
                                     "Snapshot: '%s' is %zu bytes but %zu were read — the manifest "
                                     "entry would not describe it",
                                     rel.c_str(), file_size, total_read);
                    } else {
                        crc = crc32c_finish(running);
                    }
                }
            }

            SnapshotFileEntry fe;
            fe.path   = std::move(rel);
            fe.size   = file_size;
            fe.crc32c = crc;
            manifest.files.push_back(std::move(fe));

            total_bytes += file_size;

            // Count rows from meta.json files.
            if (filename == "meta.json") {
                std::ifstream mf(path.string());
                if (mf.is_open()) {
                    std::string content((std::istreambuf_iterator<char>(mf)),
                                         std::istreambuf_iterator<char>());
                    // Extract row_count from meta.json.
                    auto rc_pos = content.find("\"row_count\":");
                    if (rc_pos != std::string::npos) {
                        rc_pos += 12;
                        uint64_t rc = 0;
                        while (rc_pos < content.size() && content[rc_pos] >= '0' && content[rc_pos] <= '9') {
                            rc = rc * 10 + static_cast<uint64_t>(content[rc_pos] - '0');
                            ++rc_pos;
                        }
                        total_rows += static_cast<size_t>(rc);
                    }
                }
            }
        }
    }

    manifest.total_bytes = total_bytes;
    manifest.total_rows  = total_rows;
    if (after_the_cut > 0) {
        OB_LOG_INFO("engine", "Snapshot at %u:%zu: %zu segment directory(ies) sealed after its cut left out - "
                              "their rows come after its position, and are sent from it",
                    manifest.wal_file_index, manifest.wal_byte_offset, after_the_cut);
    }

    // Write snapshot_manifest.json (at-most-one policy: overwrite previous), replaced whole.
    //
    // This function has always had callers on more than one thread — the multi-master io loop and the
    // replication loop are separate threads — and since #79 it also has two worker threads. Writing
    // straight onto the target let two of them interleave their JSON into one file, and nothing
    // guarded it; a temporary and a rename fixed that, with neither synced, so a power cut could keep
    // the rename and lose the bytes (#162). Now it is `write_file_atomically()` - the temporary synced
    // before the rename, the directory after - with one writer at a time, because that function's
    // temporary has one name: concurrent writers race only over which of them is last, which
    // "overwrite previous" already permits.
    //
    // Not for a snapshot without checksums (#34): a manifest whose every CRC is zero would stand in
    // the data directory as a description of files it never checked.
    if (checksum) {
        static std::mutex manifest_writer;
        std::lock_guard<std::mutex> one_at_a_time(manifest_writer);
        const std::string final_path = base_dir_ + "/snapshot_manifest.json";
        if (const int err = write_file_atomically(final_path, manifest.to_json()); err != 0) {
            // Previously both of the failures this replaces were silent, so a snapshot could report
            // success while leaving no manifest, or half of one.
            OB_LOG_ERROR("engine", "Snapshot: cannot write the manifest '%s': %s",
                         final_path.c_str(), std::strerror(err));
        }
    }

    out.create_ms = std::chrono::duration<double, std::milli>(
                        std::chrono::steady_clock::now() - t_start).count();
    OB_LOG_INFO("engine",
                "Snapshot created: files=%zu bytes=%zu rows=%zu wal=%u:%zu vector=%zu%s "
                "held=%zu%s checksums=%s in %.1f ms: the engine's lock held %.1f ms, the WAL synced "
                "without it in %.1f ms and the seals written in %.1f ms",
                manifest.files.size(), manifest.total_bytes, manifest.total_rows,
                manifest.wal_file_index, manifest.wal_byte_offset,
                out.vector.size(), out.vector_truncated ? " (truncated)" : "",
                out.held.size(), out.held_truncated ? " (truncated)" : "",
                checksum ? "computed" : "skipped", out.create_ms, out.locked_ms, sync_ms, seals_ms);

    return out;
}

void Engine::adopt_snapshot_sequence_state(
        const std::vector<SequenceTracker::VectorEntry>& vector,
        const std::vector<SequenceTracker::HeldRanges>& held) {
    std::lock_guard<std::mutex> lock(mtx_);

    seq_tracker_.reset();
    seq_tracker_.import_own_vector(vector);
    seq_tracker_.import_held(held);

    // A frontier for *our own* origin has to move the local counter with it. A node whose data
    // directory was wiped keeps its node id, so a peer can still hold records this node minted
    // before the wipe: minting from 1 again would hand out numbers the cluster has already seen,
    // and every peer would drop the new records as duplicates of rows this node no longer holds.
    const uint16_t self = mm_config_.node_id;
    for (const auto& e : vector) {
        if (e.origin == self) {
            seq_tracker_.raise_local(e.key, e.frontier);
        }
    }

    // Write it down before returning. Until the vector is in the WAL, a restart before the next
    // flush would come back with the frontiers of the contents that were just discarded.
    persist_version_vector_if_changed();
    refresh_version_vector_cache();
    if (mm_config_.enabled) note_numbering_of_installed_snapshot(vector);

    OB_LOG_INFO("engine",
                "Adopted snapshot sequence state: entries=%zu held_entries=%zu symbols=%zu",
                vector.size(), held.size(), seq_tracker_.symbol_count());
}

void Engine::adopt_store_on_disk() {
    // flush_mtx_ first: clearing stores_ destroys the ColumnarStore objects that a
    // concurrent Phase B may be iterating over.
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    std::unique_lock<std::mutex> lock(mtx_);

    // Clear all in-memory state.
    stores_.clear();
    drop_unsealed_locked();
    drop_compaction_locked();
    // A query already in flight keeps its own buffer alive through the handle it holds (#92); the
    // buffer leaves the engine here and is destroyed when that query drops it.
    {
        std::unique_lock<std::shared_mutex> books(books_mtx_);   // #292
        buffers_.clear();
    }
    pending_rows_.clear();

    // And the sequence frontier, because the contents it described are gone.
    //
    // The mesh path got this right by accident of layering: it calls
    // `adopt_snapshot_sequence_state()` immediately after this, which resets and then imports the
    // peer's vector. The **replication** path calls only this function, so a replica that
    // bootstrapped by snapshot after holding data kept a frontier describing the discarded
    // contents - and once the replication link deduplicates (#101), every record the primary sends
    // below that frontier is dropped, leaving a hole nothing refills. `multi_master.cpp` names this
    // hazard exactly ("a frontier claiming a row that does not exist, which no later catch-up will
    // ever fill") for the concurrent-apply case; this is the same hazard from the install itself.
    //
    // Harmless before that guard existed, which is why it survived here. The mesh's double reset
    // costs one map clear on a path that has just moved gigabytes.
    seq_tracker_.reset();

    // Rebuild columnar index from the new files on disk.
    combined_store_.close();
    combined_store_.open_existing();
    note_store_for_compaction();
    publish_segment_count();
    // The live books, cleared above with what they described, from the store now on disk (#235).
    restore_live_books_locked();

    // Discarding the pending rows made room, and since #137 there can be a writer asleep waiting
    // for exactly that. Without this it waits out the five-second deadline and is **refused**,
    // which is a spurious refusal rather than a hang — narrow, because a node adopting a store is
    // bootstrapping and a replica takes no client writes, but it costs one line.
    pending_cv_.notify_all();
}

bool Engine::install_snapshot(const std::string& staging_dir,
                              const SnapshotManifest& manifest) {
    std::vector<std::string> paths;
    paths.reserve(manifest.files.size());
    for (const auto& entry : manifest.files) {
        // Both the mesh and a replica come here. Check the name the index will use before
        // discarding a live book, a sequence number or a single file of the previous store.
        if (fs::path(entry.path).filename() == "meta.json") {
            if (!is_safe_snapshot_path(entry.path) || !path_stays_within(staging_dir, entry.path)) {
                OB_LOG_ERROR("engine", "Refusing an unsafe staged metadata path");
                return false;
            }
            const auto exchange =
                combined_store_.staged_exchange((fs::path(staging_dir) / entry.path).string());
            if (!exchange || dotted_exchange(*exchange)) {
                OB_LOG_ERROR("engine", "Refusing a snapshot with an unreadable or dotted exchange");
                return false;
            }
        }
        paths.push_back(entry.path);
    }

    // flush_mtx_ first: replacing the store destroys the ColumnarStore state a concurrent
    // Phase B may be iterating over (pitfall 10). Held to the end, sync included, so no flush comes
    // between the install and its sync.
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    {
        std::unique_lock<std::mutex> lock(mtx_);

        OB_LOG_INFO("engine", "Installing a snapshot of %zu file(s) from '%s'",
                    paths.size(), staging_dir.c_str());

        stores_.clear();
        drop_unsealed_locked();
        drop_compaction_locked();
        {
            std::unique_lock<std::shared_mutex> books(books_mtx_);   // #292
            buffers_.clear();
        }
        pending_rows_.clear();
        seq_tracker_.reset();

        combined_store_.close();
        if (!combined_store_.replace_from_staging(staging_dir, paths)) {
            OB_LOG_ERROR("engine",
                         "Installing the snapshot failed; this node now holds an incomplete store "
                         "and has to bootstrap again");
            return false;
        }

        OB_LOG_INFO("engine", "Snapshot installed: the store now holds %zu segment(s)",
                    combined_store_.segment_count());
        publish_segment_count();
        // The live books, cleared above with the store they described, from the one installed (#235).
        restore_live_books_locked();
        pending_cv_.notify_all();          // see adopt_store_on_disk() for why
    }

    // **On the device before anything points at it** (#162). The caller records the snapshot's WAL
    // position next - a replica in `repl_state.txt`, the mesh in the vectors it adopts - and a node
    // that resumes from that position after a power cut with half of the store on the disk serves
    // the half as the whole: nothing afterwards asks for the rest. The staged files were written
    // without a sync and renamed into place, so one syncfs() on the data directory takes both the
    // bytes and the renames. Without mtx_, like a flush's, and a failure is a failed sync like any
    // other: it freezes the checkpoints (#160), and the install is reported failed, so the position
    // is not recorded and the next bootstrap starts again.
    if (const int err = sync_segments(); err != 0) {
        std::unique_lock<std::mutex> lock(mtx_);
        freeze_checkpoints(std::string("A snapshot install's sync failed (") +
                           std::strerror(err) + ")");
        OB_LOG_ERROR("engine",
                     "The installed snapshot could not be synced (%s); its position is not "
                     "recorded, so this node bootstraps again",
                     std::strerror(err));
        return false;
    }
    OB_LOG_DEBUG("engine", "The installed snapshot is on the device");
    // The store holds rows no record of this WAL holds (#197): a new lineage, before anything
    // appends a record to the old one.
    {
        std::unique_lock<std::mutex> lock(mtx_);
        try {
            begin_wal_lineage_locked("a snapshot was installed");
        } catch (const std::exception& e) {
            OB_LOG_ERROR("engine", "The installed snapshot's WAL lineage could not begin (%s); the "
                                   "install is reported failed, so this node bootstraps again",
                         e.what());
            return false;
        }
    }
    // Its segments merge like any others, once it is on the device (#165 part 2b).
    note_store_for_compaction();
    return true;
}

void Engine::publish_segment_count() {
    const size_t segments = combined_store_.segment_count();
    registry_.set_gauge("ob_segment_count", static_cast<int64_t>(segments));
    OB_LOG_DEBUG("engine", "ob_segment_count = %zu", segments);
}

void Engine::close_legacy_numbering(size_t legacy_segments) {
    const std::string marker = base_dir_ + "/" + kNumberingClosedFile;
    std::error_code ec;
    if (fs::exists(marker, ec)) {
        OB_LOG_INFO("engine", "%zu segment(s) are from before per-origin numbers (#184); their "
                              "numbering was closed at an earlier start (%s)",
                    legacy_segments, marker.c_str());
        return;
    }

    // Every symbol the tracker holds: this node's whole history is from before the close - its
    // segments' and its WAL tail's, which the replay has just put back.
    size_t symbols = 0, moved = 0;
    {
        std::unique_lock<std::mutex> lock(mtx_);
        for (const auto& key : seq_tracker_.keys()) {
            moved += seq_tracker_.close_numbering(key);
            ++symbols;
        }
        // Written down and on the device before the note that says so: a start that finds the
        // note restores the vector, and one that finds no note closes again, which changes nothing.
        persist_version_vector_if_changed();
        if (!wal_.sync()) {
            OB_LOG_ERROR("engine", "The WAL could not be synced after closing the numbering of %zu "
                                   "symbol(s) (#187); the next start closes it again", symbols);
            return;
        }
    }
    const std::string note = "numbering from before per-origin numbers closed below " +
                             std::to_string(kClosedNumberingBase) + " for " +
                             std::to_string(symbols) + " symbol(s)\n";
    if (const int err = write_file_atomically(marker, note); err != 0) {
        OB_LOG_WARN("engine", "Could not write %s (%s): the next start closes the numbering again, "
                              "which changes nothing unless a node that joined since has written",
                    marker.c_str(), std::strerror(err));
    }
    OB_LOG_WARN("engine",
                "Closed the numbering of %zu symbol(s) written before per-origin numbers (#184, "
                "#187): %zu frontier(s) of their origins declared up to %llu, and this node's own "
                "numbers of them go on from %llu - a record missing here below that now is not "
                "caught up",
                symbols, moved, static_cast<unsigned long long>(kClosedNumberingBase - 1),
                static_cast<unsigned long long>(kClosedNumberingBase));
}

void Engine::note_numbering_of_installed_snapshot(
        const std::vector<SequenceTracker::VectorEntry>& vector) {
    // The note does not travel with a snapshot, and the state it describes does (#187): a sender
    // that closed its numbering states frontiers at the base, and this node's store now holds its
    // segments - so without the note the next start would close again, and take the records of a
    // node that joined since, numbered from 1, for ones this node has.
    const bool closed = std::any_of(vector.begin(), vector.end(), [](const auto& e) {
        return e.frontier >= kClosedNumberingBase - 1;
    });
    const std::string marker = base_dir_ + "/" + kNumberingClosedFile;
    std::error_code ec;
    if (!closed) {
        if (fs::remove(marker, ec)) {
            OB_LOG_INFO("engine", "The installed snapshot's numbering is not closed (#187): %s "
                                  "removed", marker.c_str());
        }
        return;
    }
    if (const int err = write_file_atomically(
            marker, "numbering closed by the node whose snapshot was installed\n");
        err != 0) {
        OB_LOG_WARN("engine", "Could not write %s (%s) after installing a snapshot whose numbering "
                              "is closed: the next start closes it again (#187)",
                    marker.c_str(), std::strerror(err));
        return;
    }
    OB_LOG_INFO("engine", "The installed snapshot's numbering is closed (#187): noted in %s",
                marker.c_str());
}

bool Engine::holds_no_data() {
    std::lock_guard<std::mutex> lock(mtx_);
    const size_t unsealed = unsealed_rows_.load(std::memory_order_relaxed);
    const bool empty = seq_tracker_.symbol_count() == 0 &&
                       queued_rows() == 0 &&
                       unsealed == 0 &&
                       stores_.empty() &&
                       combined_store_.segment_count() == 0;
    OB_LOG_DEBUG("engine",
                 "holds_no_data=%d (symbols=%zu pending=%zu unsealed=%zu stores=%zu segments=%zu)",
                 empty ? 1 : 0, seq_tracker_.symbol_count(), queued_rows(), unsealed,
                 stores_.size(), combined_store_.segment_count());
    return empty;
}

bool Engine::is_bootstrapping() const {
    // The engine's flag and not `repl_client_->is_bootstrapping()`: this runs on the io threads
    // without `mtx_`, under which the failover thread builds and destroys the client (#254).
    if (replica_bootstrapping_.load(std::memory_order_acquire)) {
        return true;
    }
    // And the multi-master path, which this used to miss entirely. ReplicationClient does not
    // exist in MM mode, so every caller of this — SELECT, FLUSH, and the write commands through
    // their own duplicated check — read "not bootstrapping" while an MM bootstrap was under way.
    // FLUSH is the one that mattered: it writes segments into the directory an install is about
    // to rename files into.
    if (mm_mgr_) {
        return mm_mgr_->is_bootstrapping();
    }
    return false;
}

// ── Symbol migration (sharding) ──────────────────────────────────────────────

SnapshotManifest Engine::create_symbol_snapshot(const std::string& symbol_key) {
    OB_LOG_INFO("engine", "Creating symbol snapshot: symbol_key=%s", symbol_key.c_str());

    SnapshotManifest manifest;

    {
        // flush_mtx_ before mtx_, same reason as create_snapshot().
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);
        std::unique_lock<std::mutex> lock(mtx_);

        // Flush pending rows for this symbol to columnar stores. Same reasoning as the
        // whole-engine snapshot above.
        if (!wal_.sync()) {
            throw std::runtime_error("Engine: WAL sync failed while taking a symbol snapshot");
        }
        flush_drain_pending();

        // Flush the per-symbol columnar store segment if it exists, merging the
        // metas for the same reason as create_snapshot(): a dropped meta hides the
        // rows it just wrote from every SELECT.
        auto it = stores_.find(symbol_key);
        if (it != stores_.end()) {
            // This store's blocks, since #165 part 2a: what it holds in memory is not on the disk.
            std::vector<Seal> seals = choose_seals(/*seal_all=*/false, it->second.get(), kNoRowLimit);
            const std::exception_ptr failure = write_seals(seals);
            segment_merge_refused_.fetch_add(merge_seals_locked(seals), std::memory_order_relaxed);
            if (failure) std::rethrow_exception(failure);
        }

        // Capture WAL position atomically with the flush.
        // One load: a manifest is what a joining peer catches up from, so a pair assembled from two
        // moments points it at a position that never existed.
        const WalPosition manifest_pos = wal_.current_position();
        manifest.wal_file_index  = manifest_pos.file_index;
        manifest.wal_byte_offset = manifest_pos.offset;
    }

    // The wall clock: a creation time a reader can put a date on. It read `steady_clock` - a count
    // from this machine's boot, which no reader can - until #163 swept for that shape.
    manifest.created_at_ns = wall_clock_ns();

    // Stub: in a full implementation, enumerate segment files for this symbol
    // and populate manifest.files with per-symbol data.
    // For now, return the manifest with WAL position but no files.

    return manifest;
}

void Engine::load_symbol_snapshot(const std::string& symbol_key,
                                  const SnapshotManifest& manifest) {
    OB_LOG_INFO("engine", "Loading symbol snapshot: symbol_key=%s files=%zu",
                symbol_key.c_str(), manifest.files.size());

    // Stub: in a full implementation, load segments into per-symbol ColumnarStore
    // and restore SoA buffer from the snapshot data.
    // Requires ShardCoordinator (Task 8) for the full migration flow.
    (void)symbol_key;
    (void)manifest;
}

std::vector<uint8_t> Engine::get_symbol_wal_delta(const std::string& symbol_key,
                                                   uint32_t from_file,
                                                   size_t from_offset) {
    OB_LOG_DEBUG("engine", "Getting WAL delta: symbol_key=%s from_file=%u from_offset=%zu",
                 symbol_key.c_str(), from_file, from_offset);

    // Stub: in a full implementation, filter WAL records for the given symbol
    // from the specified position and return serialized delta bytes.
    // Requires WAL reader with symbol filtering (Task 8 migration flow).
    (void)symbol_key;
    (void)from_file;
    (void)from_offset;
    return {};
}

bool Engine::is_symbol_migrated(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    return migrated_symbols_.count(symbol_key) > 0;
}

void Engine::freeze_symbol(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    frozen_symbols_.insert(symbol_key);
    OB_LOG_INFO("engine", "Writes of %s refused while it moves to another shard (#196)",
                symbol_key.c_str());
}

void Engine::thaw_symbol(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (frozen_symbols_.erase(symbol_key) > 0) {
        OB_LOG_INFO("engine", "Writes of %s taken again", symbol_key.c_str());
    }
}

bool Engine::is_symbol_frozen(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    return frozen_symbols_.count(symbol_key) > 0;
}

std::vector<SegmentMeta> Engine::seal_symbol(const std::string& symbol_key) {
    const auto started = std::chrono::steady_clock::now();
    // One seal at a time, and the store stays: every mutator of stores_ holds flush_mtx_.
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    ColumnarStore* store = nullptr;
    {
        std::unique_lock<std::mutex> lock(mtx_);
        if (!wal_.sync()) {
            throw std::runtime_error("Engine: WAL sync failed while sealing " + symbol_key +
                                     " to move it");
        }
        note_wal_synced();
        flush_drain_pending();
        auto it = stores_.find(symbol_key);
        if (it != stores_.end()) store = it->second.get();
    }
    if (store != nullptr) {
        // Written without the engine's lock, as a tick writes its seals, so the other symbols'
        // writers do not wait for this one's segments; none of its own is taken meanwhile, because
        // a migration seals it frozen. Claimed by nothing until a tick's sync covers them.
        std::vector<Seal> seals = choose_seals(/*seal_all=*/false, store, kNoRowLimit);
        const std::exception_ptr failure = write_seals(seals);
        {
            std::unique_lock<std::mutex> lock(mtx_);
            segment_merge_refused_.fetch_add(merge_seals_locked(seals), std::memory_order_relaxed);
            publish_segment_count();
        }
        if (failure) std::rethrow_exception(failure);
    }
    std::vector<SegmentMeta> out = combined_store_.segments_of(symbol_key);
    uint64_t rows = 0;
    for (const auto& meta : out) rows += meta.row_count;
    OB_LOG_INFO("engine", "Sealed %s to move it: %zu segment(s), %llu row(s), %.1f ms",
                symbol_key.c_str(), out.size(), static_cast<unsigned long long>(rows),
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - started)
                    .count());
    return out;
}

bool Engine::read_symbol_segment(const SegmentMeta& meta,
                                 const std::function<void(const SnapshotRow&)>& cb) const {
    return combined_store_.read_segment(meta, cb);
}

bool Engine::holds_symbol(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    return holds_symbol_locked(symbol_key);
}

bool Engine::holds_symbol_locked(const std::string& symbol_key) const {
    // Caller holds mtx_. A row queued or in a block has a store and a live book; one on the disk,
    // after a restart, may have neither yet.
    return stores_.count(symbol_key) > 0 || buffers_.count(symbol_key) > 0 ||
           combined_store_.holds_dotted(symbol_key);
}

size_t Engine::drop_symbol(const std::string& symbol_key) {
    // Everything sealed and synced, and a checkpoint past the symbol's last record appended - even
    // when this flush seals nothing, because the last checkpoint can be older than a seal that
    // claimed nothing (seal_symbol()), and a restart replays from it: its records would come back
    // with no segment to say they are stored.
    flush_everything(/*claim_regardless=*/true);
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    // Before anything is removed, so that a refusal leaves everything as it was. A snapshot taking a
    // pin after this waits for flush_mtx_ to flush, and its manifest then names none of these files.
    if (const int pins = segment_file_pins_->load(std::memory_order_acquire); pins > 0) {
        OB_LOG_WARN("engine", "Not dropping %s: %d snapshot pin(s) hold the segment files for a "
                              "transfer", symbol_key.c_str(), pins);
        throw std::runtime_error("a snapshot being sent holds the segment files; drop " + symbol_key +
                                 " once it is sent");
    }
    std::unique_lock<std::mutex> lock(mtx_);
    if (checkpoints_frozen()) {
        OB_LOG_ERROR("engine", "Not dropping %s: the checkpoints froze at a failed sync, so a restart "
                               "replays from before them and would bring its records back",
                     symbol_key.c_str());
        throw std::runtime_error("the checkpoints froze at a failed sync, and a restart would replay " +
                                 symbol_key + " back; restart this node and drop it then");
    }
    const std::vector<SegmentMeta> segments = combined_store_.segments_of(symbol_key);
    std::vector<std::string> dirs;
    std::unordered_set<std::string> parents;   // where its segments are, and its merges' inputs
    dirs.reserve(segments.size());
    for (const auto& meta : segments) {
        dirs.push_back(meta.dir_path);
        parents.insert(std::filesystem::path(meta.dir_path).parent_path().string());
    }
    const size_t removed = combined_store_.remove_segments(dirs);
    // The inputs of its merges that wait to be removed go now: a start keeps an input it finds
    // without the merged segment that names it, and that segment is gone. An input is its merged
    // segment's neighbour, in the symbol's directory.
    size_t inputs = 0;
    size_t waiting = 0;
    for (RetiredInputs& r : retired_inputs_) {
        std::vector<std::string> kept;
        for (const std::string& dir : r.dirs) {
            if (parents.count(std::filesystem::path(dir).parent_path().string()) == 0) {
                kept.push_back(dir);
                continue;
            }
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
            if (ec) {
                OB_LOG_ERROR("engine", "Dropping %s: cannot remove %s, which a merge replaced (%s)",
                             symbol_key.c_str(), dir.c_str(), ec.message().c_str());
            } else {
                ++inputs;
            }
        }
        r.dirs = std::move(kept);
        waiting += r.dirs.size();
    }
    retired_inputs_.erase(std::remove_if(retired_inputs_.begin(), retired_inputs_.end(),
                                         [](const RetiredInputs& r) { return r.dirs.empty(); }),
                          retired_inputs_.end());
    registry_.set_gauge("ob_segments_awaiting_removal", static_cast<int64_t>(waiting));
    // A merge of its segments written and not yet published goes too, with its output.
    for (auto it = staged_merges_.begin(); it != staged_merges_.end();) {
        if (it->output.symbol + "." + it->output.exchange != symbol_key) {
            ++it;
            continue;
        }
        std::error_code ec;
        std::filesystem::remove_all(it->output.dir_path, ec);
        it = staged_merges_.erase(it);
    }
    for (auto it = compaction_partitions_.begin(); it != compaction_partitions_.end();) {
        if (it->first.symbol + "." + it->first.exchange == symbol_key) {
            it = compaction_partitions_.erase(it);
        } else {
            ++it;
        }
    }
    auto st = stores_.find(symbol_key);
    if (st != stores_.end()) {
        ColumnarStore* store = st->second.get();
        const auto u = unsealed_.find(store);
        if (u != unsealed_.end() && !u->second.blocks.empty()) {
            // The flush above sealed every block, and nothing writes the symbol since.
            OB_LOG_ERROR("engine", "Dropping %s: a block of it was written after the seal - its rows "
                                   "stay", symbol_key.c_str());
        } else {
            if (u != unsealed_.end()) unsealed_.erase(u);   // keyed by the store destroyed below
            block_rows_hint_.erase(store);
            stores_.erase(st);
        }
    }
    {
        std::unique_lock<std::shared_mutex> books(books_mtx_);   // #292
        buffers_.erase(symbol_key);
    }
    publish_segment_count();
    registry_.set_gauge("ob_symbol_count", static_cast<int64_t>(buffers_.size()));
    OB_LOG_INFO("engine", "Dropped %s: %zu segment(s) of %zu removed and %zu replaced input(s) of its "
                          "merges, its store and live book with them (#196)",
                symbol_key.c_str(), removed, dirs.size(), inputs);
    return removed;
}

uint64_t Engine::begin_adoption(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (holds_symbol_locked(symbol_key)) {
        OB_LOG_WARN("engine", "Not adopting %s: this node holds rows of it already", symbol_key.c_str());
        return 0;
    }
    const uint64_t adoption = ++last_adoption_;
    adoptions_[symbol_key] = adoption;
    if (migrated_symbols_.erase(symbol_key) > 0) {
        OB_LOG_INFO("engine", "%s was migrated away from this node and is coming back: its writes are "
                              "no longer refused as migrated", symbol_key.c_str());
    }
    OB_LOG_INFO("engine", "Adoption %llu of %s begun: the writes taken on it are stored (#196)",
                static_cast<unsigned long long>(adoption), symbol_key.c_str());
    return adoption;
}

void Engine::end_adoption(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);
    const auto a = adoptions_.find(symbol_key);
    if (a == adoptions_.end()) return;
    OB_LOG_INFO("engine", "Adoption %llu of %s ended: the map names this shard for it",
                static_cast<unsigned long long>(a->second), symbol_key.c_str());
    adoptions_.erase(a);
}

size_t Engine::abandon_adoption(const std::string& symbol_key) {
    {
        // First, so that no write taken on it is stored after the drop below.
        std::lock_guard<std::mutex> lock(mtx_);
        const auto a = adoptions_.find(symbol_key);
        if (a != adoptions_.end()) {
            OB_LOG_INFO("engine", "Adoption %llu of %s abandoned: a write taken on it is refused from "
                                  "here", static_cast<unsigned long long>(a->second), symbol_key.c_str());
            adoptions_.erase(a);
        }
    }
    return drop_symbol(symbol_key);
}

void Engine::mark_symbol_migrated(const std::string& symbol_key) {
    std::unique_lock<std::mutex> lock(mtx_);
    migrated_symbols_.insert(symbol_key);
    OB_LOG_INFO("engine", "Marking symbol as migrated: symbol_key=%s", symbol_key.c_str());
}

void Engine::set_replica_bootstrapping(bool bootstrapping) {
    const bool was = replica_bootstrapping_.exchange(bootstrapping, std::memory_order_acq_rel);
    if (was != bootstrapping) {
        OB_LOG_INFO("engine", "replica snapshot bootstrap %s: reads, flushes and backups %s",
                    bootstrapping ? "began" : "ended",
                    bootstrapping ? "answer bootstrapping until it ends" : "are served again");
    }
}

// ── RoleTransitionHandler implementation ──────────────────────────────────────

void Engine::promote_to_primary(const EpochValue& new_epoch) {
    std::unique_lock<std::mutex> lock(mtx_);

    // Stop ReplicationClient if running.
    //
    // Ownership is taken **under** the lock and the object is destroyed through the local, which
    // is the same shape `demote_to_replica()` uses ten lines further down — and whose comment
    // there says "for the reason above" about a reason this site used to break. It wrote
    // `repl_client_.reset()` with `mtx_` released while every reader of that pointer holds it, so
    // the member was written unlocked: #122.
    //
    // The unlock is still needed and is not the defect. `stop()` joins the client's threads, and
    // holding `mtx_` across a join that the joined thread may need is #79's deadlock. What moves
    // is only *when the member is written*: the move happens with the lock held, and the
    // destruction happens on a local nobody else can reach.
    //
    // The ordering the paragraph below depends on is unchanged: `stop()` and the destructor both
    // run before `discard_saved_replication_position()`.
    if (std::unique_ptr<ReplicationClient> client = std::move(repl_client_)) {
        lock.unlock();
        client->stop();
        client.reset();
        lock.lock();
    }

    // After the client is gone, and that ordering is load-bearing rather than tidy:
    // `ReplicationClient::stop()` ends with `save_state()`, so a deletion that ran first would be
    // undone by the client on its way out - and this node would come back after a restart resuming
    // from a stream it no longer follows.
    discard_saved_replication_position();

    // Increment epoch and write Epoch_Record to WAL.
    current_epoch_.store(new_epoch.term, std::memory_order_release);
    wal_.set_epoch(new_epoch.term);
    wal_.append_epoch(new_epoch);

    // Update gauge: current epoch after promotion.
    registry_.set_gauge("ob_current_epoch", static_cast<int64_t>(new_epoch.term));

    // Start ReplicationManager if not already running.
    if (!repl_mgr_ && repl_config_.port > 0) {
        repl_mgr_ = std::make_unique<ReplicationManager>(repl_config_, wal_, this);
        lock.unlock();
        repl_mgr_->start();
        lock.lock();
    }

    node_role_.store(NodeRole::PRIMARY, std::memory_order_release);

    // Toggle dynamic read-only flag: PRIMARY accepts writes.
    read_only_.store(false, std::memory_order_release);
    // The only place writes open again (#204): last, once this node is primary in every answer.
    writes_closed_.store(false, std::memory_order_relaxed);

    // Update metrics registry node role.
    registry_.set_node_role("primary");

    OB_LOG_INFO("engine", "promoted to PRIMARY, epoch=%" PRIu64, new_epoch.term);
}

void Engine::close_writes_locked() {
    writes_closed_.store(true, std::memory_order_relaxed);
    node_role_.store(NodeRole::REPLICA, std::memory_order_release);

    // Toggle dynamic read-only flag: REPLICA rejects writes.
    read_only_.store(true, std::memory_order_release);

    // Update metrics registry node role and epoch gauge.
    registry_.set_node_role("replica");
    registry_.set_gauge("ob_current_epoch",
                        static_cast<int64_t>(current_epoch_.load(std::memory_order_relaxed)));
}

std::optional<StreamPosition> Engine::step_down_for_handover() {
    std::unique_lock<std::mutex> lock(mtx_);
    close_writes_locked();
    if (!repl_mgr_) {
        OB_LOG_INFO("engine", "stepped down for a handover: writes are closed, and this node serves "
                              "no replication stream");
        return std::nullopt;
    }
    // Every write answered OK was appended and broadcast under this lock before it was taken, so
    // nothing acknowledged lies past this point - and nothing can be appended after it.
    const WalPosition end = repl_mgr_->last_broadcast_end();
    OB_LOG_INFO("engine", "stepped down for a handover: writes are closed, and the replication "
                          "stream ends at %u:%u and stays up until a successor is followed",
                end.file_index, end.offset);
    return StreamPosition{wal_identity(), end.file_index, end.offset};
}

// ── Joining a stream (#215) ─────────────────────────────────────────────────

std::optional<JoiningStream> Engine::joining_stream() {
    const std::string path = joining_path();
    std::FILE* f = std::fopen(path.c_str(), "r");
    if (f == nullptr) {
        if (errno == ENOENT) return std::nullopt;
        // A record that exists and cannot be read is not evidence that this node holds the stream.
        return JoiningStream{0, 0, "unreadable", path};
    }
    JoiningStream joining{};
    joining.path = path;
    bool named_stream = false;
    char line[128];
    char reason[32] = {};
    while (std::fgets(line, sizeof(line), f)) {
        uint64_t value = 0;
        if (std::sscanf(line, "stream_id=%" SCNu64, &value) == 1) {
            joining.stream_id = value;
            named_stream = true;
        } else if (std::sscanf(line, "since_ns=%" SCNu64, &value) == 1) {
            joining.since_ns = value;
        } else if (std::sscanf(line, "reason=%31s", reason) == 1) {
            joining.reason = reason;
        }
    }
    std::fclose(f);
    // Half a record is still a record: a node that wrote one was giving up its store.
    if (!named_stream || joining.reason.empty()) joining.reason = "unreadable";
    return joining;
}

void Engine::begin_joining(uint64_t stream_id, const char* reason) {
    const std::string path = joining_path();
    char content[160];
    const int len = std::snprintf(content, sizeof(content),
                                  "stream_id=%" PRIu64 "\nsince_ns=%" PRIu64 "\nreason=%s\n",
                                  stream_id, wall_clock_ns(), reason);
    const int err = (len > 0 && static_cast<size_t>(len) < sizeof(content))
                        ? write_file_atomically(path, std::string_view(content, static_cast<size_t>(len)))
                        : EOVERFLOW;
    if (err != 0) {
        OB_LOG_ERROR("engine",
                     "cannot record that this node is joining stream %" PRIu64 " (%s) in %s: %s - "
                     "the store is kept, and replication will try again (#215)",
                     stream_id, reason, path.c_str(), std::strerror(err));
        throw std::runtime_error("cannot record the joining of stream " + std::to_string(stream_id) +
                                 " in " + path + ": " + std::strerror(err));
    }
    registry_.set_gauge("ob_replica_joining", 1);
    OB_LOG_INFO("engine",
                "joining stream %" PRIu64 " (%s): this node holds no complete stream until the "
                "primary says its catch-up has ended, and does not stand for election until then "
                "(#215) - %s",
                stream_id, reason, path.c_str());
}

void Engine::end_joining(uint64_t stream_id, const std::string& how) {
    const std::string path = joining_path();
    if (::unlink(path.c_str()) != 0) {
        const int err = errno;
        if (err == ENOENT) {
            registry_.set_gauge("ob_replica_joining", 0);
            return;
        }
        OB_LOG_WARN("engine",
                    "cannot remove %s (%s): this node stays out of elections until the next end of "
                    "a catch-up removes it, or an operator does (#215)",
                    path.c_str(), std::strerror(err));
        return;
    }
    if (const int err = sync_directory(base_dir_); err != 0) {
        OB_LOG_WARN("engine",
                    "removed %s but could not sync %s (%s): a power cut may bring the record back, "
                    "and this node would wait for the next end of a catch-up before standing (#215)",
                    path.c_str(), base_dir_.c_str(), std::strerror(err));
    }
    registry_.set_gauge("ob_replica_joining", 0);
    OB_LOG_INFO("engine",
                "no longer joining stream %" PRIu64 ": %s - this node may stand for election again "
                "(#215)",
                stream_id, how.c_str());
}

std::optional<StreamPosition> Engine::replicated_position() {
    // Under the lock that replaces `repl_client_`, so the client cannot be moved out and destroyed
    // while it is asked. The reading itself takes no lock.
    std::lock_guard<std::mutex> lock(mtx_);
    if (!repl_client_) return std::nullopt;
    return repl_client_->stream_position();
}

void Engine::demote_to_replica(const std::string& new_primary_address) {
    std::unique_lock<std::mutex> lock(mtx_);

    // Writes close first, under the lock every write holds from its WAL append to its broadcast
    // (#204). This used to come after the replication manager was stopped below, and `stop()` joins
    // its thread - 106 ms in one measured FAILOVER, during which writes reached the WAL and an OK
    // but no replica, because the manager they would have been broadcast through was already gone:
    // 4308 acknowledged writes the new primary never had.
    close_writes_locked();

    if (new_primary_address.empty()) {
        // Nobody to follow yet - a lease lost, or a handover whose successor has not stood. The
        // stream stays up: this node takes no more writes, and its replicas - the successor among
        // them - can still take the end of its log from it. It ends when this node follows
        // somebody, below, which the REPLICA branch of the failover monitor does as soon as a
        // leader is published (#201). Stopping it here is what made the end of every handover's
        // log something no replica could still receive.
        OB_LOG_INFO("engine", "demoted to REPLICA, primary=");
        if (repl_mgr_) {
            const WalPosition end = repl_mgr_->last_broadcast_end();
            OB_LOG_INFO("engine", "the replication stream this node serves stays up until it follows "
                                  "a primary; it ends at %u:%u", end.file_index, end.offset);
        }
        return;
    }

    // Following somebody, so the stream this node served ends: a node never serves one stream while
    // it replays another.
    //
    // Ownership is taken **under the lock**, so a second demotion sees nullptr rather than an object
    // the first one is in the middle of destroying.
    //
    // The old shape read `repl_mgr_`, released `mtx_` to call `stop()`, relocked and reset. Two
    // concurrent demotions both passed the null check, both entered that window, and the second
    // operated on a manager the first was tearing down. A graceful `FAILOVER` reaches exactly that:
    // the outgoing primary revokes its own lease, so #82's unconditional lease-lost demotion runs
    // alongside the handover's own — and the node died with SIGABRT (diagnosed in #86, fixed as
    // #88).
    //
    // Same pattern as `AsyncSnapshotBuilder::shutdown()`, which moves the thread out under its
    // mutex before joining. The release of `mtx_` is still needed: `stop()` joins a thread that can
    // be waiting on this very lock.
    if (std::unique_ptr<ReplicationManager> mgr = std::move(repl_mgr_)) {
        const WalPosition end = mgr->last_broadcast_end();
        OB_LOG_INFO("engine", "the replication stream this node served ends at %u:%u - it follows %s "
                              "from here", end.file_index, end.offset, new_primary_address.c_str());
        lock.unlock();
        mgr->stop();
        mgr.reset();
        lock.lock();
    }

    // Start ReplicationClient to new primary.
    {
        // Stop existing ReplicationClient if running (may have been started
        // from static --primary-host config or a previous demote).
        // Ownership taken under the lock, for the reason above.
        if (std::unique_ptr<ReplicationClient> client = std::move(repl_client_)) {
            lock.unlock();
            client->stop();
            client.reset();
            lock.lock();
        }

        // Nothing is discarded here, and nothing is deleted here. This function used to wipe the
        // store and remove the saved position, which is #101: it made a node that had merely
        // restarted re-sync a full store from its primary, because entering replication is exactly
        // when the position it had is worth the most.
        //
        // The decision needs a fact this function cannot have. Whether what this node holds is a
        // prefix of the stream it is about to follow depends on *which* stream that is, and the
        // primary's identity is known only after the connection - so the call moved to
        // `ReplicationClient::resolve_stream_identity()`, which asks before it asks for a position
        // and discards only on a mismatch. Deliberately not a branch on which caller demoted us:
        // three of the four are role changes and one is process start, that list grows, and the
        // condition is a property of the data rather than of the path here (requirement 2.1).
        //
        // A node that held PRIMARY in this process still discards, and that falls out of
        // `promote_to_primary()` deleting the position rather than from a check of its own: with no
        // position saved there is no identity to match, and no match means start over.

        // Parse host:port from address; an IPv6 host is in brackets.
        ReplicationClientConfig cfg = repl_client_config_;
        if (net::split_host_port(new_primary_address, cfg.primary_host, cfg.primary_port) &&
            cfg.primary_port != 0) {
            repl_client_ = std::make_unique<ReplicationClient>(cfg, *this);
            lock.unlock();
            repl_client_->start();
            lock.lock();
        } else {
            OB_LOG_WARN("engine", "the new primary's address '%s' is not host:port; not following it",
                        new_primary_address.c_str());
        }
    }

    OB_LOG_INFO("engine", "demoted to REPLICA, primary=%s",
                new_primary_address.c_str());
}

std::pair<uint32_t, size_t> Engine::get_wal_position() const {
    // One load, and that is the whole of #85. This used to be two - the index on one line and the
    // offset on the next - so a rotation between them returned a fresh file index carrying the
    // previous file's offset: a position that never existed. It feeds
    // `FailoverManager::publish_position_if_due()`, and election deference compares published
    // positions to pick the replica furthest ahead (#70, #72), where such a pair reads as a
    // candidate that went backwards by a whole file.
    const WalPosition pos = wal_.current_position();
    return {pos.file_index, pos.offset};
}

EpochValue Engine::get_current_epoch() const {
    return EpochValue{current_epoch_.load(std::memory_order_acquire)};
}

void Engine::truncate_and_rebootstrap(const EpochValue& new_epoch,
                                      const std::string& primary_address) {
    current_epoch_.store(new_epoch.term, std::memory_order_release);

    // Request snapshot from new primary via ReplicationClient.
    OB_LOG_INFO("engine", "re-bootstrapping from %s, epoch=%" PRIu64,
                primary_address.c_str(), new_epoch.term);
}

NodeRole Engine::node_role() const {
    return node_role_.load(std::memory_order_acquire);
}

void Engine::set_read_only(bool read_only) {
    read_only_.store(read_only, std::memory_order_release);
    OB_LOG_DEBUG("engine", "read-only set to %s", read_only ? "true" : "false");
}

uint64_t Engine::current_epoch() const {
    return current_epoch_.load(std::memory_order_acquire);
}

void Engine::note_primary_epoch(uint64_t epoch) {
    uint64_t known = current_epoch_.load(std::memory_order_acquire);
    while (epoch > known) {
        if (current_epoch_.compare_exchange_weak(known, epoch,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
            OB_LOG_INFO("engine", "epoch advanced to %" PRIu64 " (announced by the primary), was %"
                        PRIu64, epoch, known);
            registry_.set_gauge("ob_current_epoch", static_cast<int64_t>(epoch));
            return;
        }
        // The CAS wrote `known` back with whatever is there now; the loop condition re-decides,
        // because a promotion that ran alongside this may already be ahead of what we were told.
    }
}

std::string Engine::handle_role_command() const {
    NodeRole role = node_role_.load(std::memory_order_acquire);
    uint64_t epoch = current_epoch_.load(std::memory_order_acquire);

    switch (role) {
    case NodeRole::PRIMARY:
        return "PRIMARY " + std::to_string(epoch) + "\n";
    case NodeRole::REPLICA: {
        std::string addr;
        if (failover_mgr_) {
            addr = failover_mgr_->primary_address();
        }
        return "REPLICA " + addr + " " + std::to_string(epoch) + "\n";
    }
    case NodeRole::MULTI_MASTER: {
        std::string hlc_str = "0.0.0";
        size_t peer_count = 0;
        if (hlc_) {
            hlc_str = hlc_->current().to_string();
        }
        if (mm_mgr_) {
            peer_count = mm_mgr_->connected_peer_count();
        }
        return "MULTI_MASTER " + std::to_string(mm_config_.node_id) + " " +
               hlc_str + " " + std::to_string(peer_count) + "\n";
    }
    case NodeRole::STANDALONE:
    default:
        return "STANDALONE\n";
    }
}

std::string Engine::handle_failover_command(const std::string& target_node_id) {
    if (node_role_.load(std::memory_order_acquire) != NodeRole::PRIMARY) {
        return "ERR not_primary\n";
    }
    if (!failover_mgr_) {
        return "ERR failover_not_configured\n";
    }

    using HandoverResult = FailoverManager::HandoverResult;
    const HandoverResult result =
        failover_mgr_->initiate_graceful_failover(target_node_id);

    OB_LOG_INFO("engine", "FAILOVER command: target=%s result=%d",
                target_node_id.c_str(), static_cast<int>(result));

    // Distinct codes so an operator can tell a typo in a node id from a
    // coordinator problem. Previously every failure was "failover_failed".
    switch (result) {
    case HandoverResult::OK:
        // Note: OK means the handover was initiated, not that it finished.
        // Confirmation is ROLE reporting PRIMARY on the target node.
        return "OK\n";
    case HandoverResult::NOT_PRIMARY:
        return "ERR not_primary\n";
    case HandoverResult::NOT_CONFIGURED:
        return "ERR failover_not_configured\n";
    case HandoverResult::INVALID_TARGET:
        return "ERR invalid_target " + target_node_id + "\n";
    case HandoverResult::UNKNOWN_TARGET:
        return "ERR unknown_target " + target_node_id + "\n";
    case HandoverResult::COORDINATOR_ERROR:
        break;
    }
    return "ERR failover_failed\n";
}

// ── Private helpers ───────────────────────────────────────────────────────────

SoABuffer& Engine::get_or_create_buffer(const std::string& symbol,
                                         const std::string& exchange) {
    return get_or_create_buffer(symbol + "." + exchange, symbol.c_str(), exchange.c_str());
}

SoABuffer& Engine::get_or_create_buffer(const std::string& key, const char* symbol,
                                        const char* exchange) {
    return *get_or_create_book(key, symbol, exchange).buffer;
}

Engine::LiveBook& Engine::get_or_create_book(const std::string& key, const char* symbol,
                                             const char* exchange) {
    auto it = buffers_.find(key);
    if (it != buffers_.end()) return it->second;

    auto buf = book_arena_ ? std::allocate_shared<SoABuffer>(BookArenaAllocator<SoABuffer>(book_arena_))
                           : std::make_shared<SoABuffer>();
    buf->bid.depth = 0;
    buf->ask.depth = 0;
    buf->bid.version.store(0, std::memory_order_relaxed);
    buf->ask.version.store(0, std::memory_order_relaxed);
    buf->sequence_number.store(0, std::memory_order_relaxed);
    buf->last_timestamp_ns.store(0, std::memory_order_relaxed);
    std::strncpy(buf->symbol,   symbol,   sizeof(buf->symbol)   - 1);
    std::strncpy(buf->exchange, exchange, sizeof(buf->exchange) - 1);

    // The name its rows will carry, made now with the book: a write of this pair then finds it by
    // comparing two strings rather than hashing them (#270).
    const RowName& name = row_names_.of(symbol, exchange);
    // Put in whole, under the map's lock (#292): a read finding books without `mtx_` sees the book with
    // its buffer or not at all, and a rehash never under it.
    std::unique_lock<std::shared_mutex> books(books_mtx_);
    LiveBook& ref = buffers_.emplace(key, LiveBook{std::move(buf), &name}).first->second;
    books.unlock();
    OB_LOG_DEBUG("engine", "a book for %s made, %zu books", key.c_str(), buffers_.size());

    // Update gauge: symbol count after adding new symbol.
    registry_.set_gauge("ob_symbol_count", static_cast<int64_t>(buffers_.size()));
    registry_.set_gauge("ob_book_arena_regions", static_cast<int64_t>(book_arena_regions()));

    return ref;
}

void Engine::set_book_huge_pages(bool on) {
    std::lock_guard<std::mutex> lock(mtx_);
    if (on == (book_arena_ != nullptr)) return;
    if (!buffers_.empty()) {
        throw std::logic_error("--book-huge-pages decides where books are made, and " +
                               std::to_string(buffers_.size()) + " are made already");
    }
    book_arena_ = on ? std::make_shared<BookArena>(/*huge_pages=*/true) : nullptr;
    registry_.set_gauge("ob_book_arena_regions", 0);
    OB_LOG_INFO("engine", "books are made %s", on ? "in 2 MiB regions advised for huge pages"
                                                  : "on the heap, each its own allocation");
}

void Engine::set_segment_version(uint32_t version) {
    if (!columnar_format_readable(version)) {
        throw std::invalid_argument("segment format " + std::to_string(version) + " is not one this build writes");
    }
    seal_format_.version = version;
    merge_format_.version = version;
    std::lock_guard<std::mutex> lock(mtx_);
    for (auto& [key, store] : stores_) store->set_segment_format(seal_format_);
    OB_LOG_INFO("engine", "new segments are written in format %u", version);
}

void Engine::set_decoded_columns_budget(size_t bytes) {
    combined_store_.set_decoded_columns_budget(bytes);
    registry_.set_gauge("ob_decoded_columns_budget_bytes", static_cast<int64_t>(bytes));
    OB_LOG_INFO("engine", "decoded columns held between queries: %zu MiB%s", bytes >> 20,
                bytes == 0 ? " (off)" : "");
}

void Engine::publish_decoded_columns() {
    const DecodedColumnsBudget::Stats s = combined_store_.decoded_columns_stats();
    publish_counter_delta("ob_decoded_columns_hits_total", s.hits, published_decoded_hits_);
    publish_counter_delta("ob_decoded_columns_misses_total", s.misses, published_decoded_misses_);
    publish_counter_delta("ob_decoded_columns_evictions_total", s.evictions,
                          published_decoded_evictions_);
    publish_counter_delta("ob_decoded_columns_chunks_passed_total", s.chunks_passed,
                          published_decoded_chunks_passed_);
    registry_.set_gauge("ob_decoded_columns_bytes", static_cast<int64_t>(s.held_bytes));
    registry_.set_gauge("ob_decoded_columns_budget_bytes", static_cast<int64_t>(s.limit_bytes));
    publish_counter_delta("ob_decoded_columns_arena_fallbacks_total", s.arena.fallbacks,
                          published_decoded_arena_fallbacks_);
    registry_.set_gauge("ob_decoded_columns_arena_bytes", static_cast<int64_t>(s.arena.mapped_bytes));
    registry_.set_gauge("ob_decoded_columns_arena_free_bytes", static_cast<int64_t>(s.arena.free_bytes));
    registry_.set_gauge("ob_decoded_columns_arena_regions", static_cast<int64_t>(s.arena.regions));
}

void Engine::set_segment_formats(const ColumnarStore::SegmentFormat& seal,
                                 const ColumnarStore::SegmentFormat& merge) {
    seal_format_ = seal;
    merge_format_ = merge;
    std::lock_guard<std::mutex> lock(mtx_);
    for (auto& [key, store] : stores_) store->set_segment_format(seal_format_);
}

ColumnarStore& Engine::get_or_create_store(const std::string& symbol,
                                            const std::string& exchange, bool mtx_held) {
    const std::string key = symbol + "." + exchange;
    auto it = stores_.find(key);
    if (it != stores_.end()) return *it->second;

    // Its segments go to combined_store_, which every query reads and retention prunes, so this
    // store keeps no index of its own (#165).
    auto store = std::make_unique<ColumnarStore>(base_dir_, ColumnarStore::kDefaultSegmentDurationNs,
                                                 ColumnarStore::OwnIndex::kNo);
    store->set_symbol_exchange(symbol, exchange);
    // Whose rows are its own (#184): the segments it seals record their highest number.
    store->set_own_origin(mm_config_.enabled ? mm_config_.node_id : 0);
    store->set_segment_format(seal_format_);
    auto& ref = *store;
    if (mtx_held) {
        stores_[key] = std::move(store);
    } else {
        std::lock_guard<std::mutex> lock(mtx_);
        stores_[key] = std::move(store);
    }
    OB_LOG_DEBUG("engine", "new columnar store for %s", key.c_str());
    return ref;
}

void Engine::request_flush() {
    {
        std::lock_guard<std::mutex> lock(flush_stop_mtx_);
        flush_now_.store(true, std::memory_order_relaxed);
    }
    flush_stop_cv_.notify_all();
}

bool Engine::await_pending_room(std::unique_lock<std::mutex>& lock) {
    // Room is two things (#190 step 9): space in the pending queue, and - under `interval` - WAL
    // waiting for a sync within what one sync may write. The second is what bounds a writer's wait
    // on a device slower than the writes: the queue alone let a million rows' WAL, 34 MB, wait for
    // one sync, and at 5 MB/s that sync outlasted the deadline. `every` syncs each run on the
    // writer's own thread and `none` never syncs, so under those there is no sync to wait for.
    const bool budgeted = fsync_policy_ == FsyncPolicy::INTERVAL;
    const auto unsynced = [this]() { return wal_.bytes_appended() - wal_.bytes_synced(); };
    const auto queue_has_room = [this]() { return queued_rows() < MAX_PENDING_ROWS; };
    const auto wal_has_room = [&]() { return !budgeted || unsynced() < sync_budget_.bytes(); };
    const auto room = [&]() {
        return (queue_has_room() && wal_has_room()) || stop_flush_.load(std::memory_order_relaxed);
    };
    // The sync a writer will need is asked for at half the budget, so that it can run while the
    // writer fills the other half. Measured on the m9g.xlarge at 5-15 MB/s against asking only at
    // the whole budget: the writers' waits for it fell from 8-38 a round to 6-15, and the 5-10% of
    // throughput the budget costs against master there did not come back - so that cost is not the
    // sync and the writing taking turns, and what it is has not been measured yet (#190 step 9,
    // evidence/2026-10-14-wal-sync-budget/). Once per request: the flag says one is outstanding.
    if (budgeted && unsynced() >= sync_budget_.bytes() / 2 &&
        !flush_now_.load(std::memory_order_relaxed)) {
        request_flush();
    }
    if (room()) {
        // The episode has to be closed here as well as after a wait, because the writer that
        // ends it is usually one that never waited: the flush drains the queue, and the next
        // write walks straight through. Closing it only on the waiting path would leave the
        // "room again" line for whichever later writer happened to block, or for never.
        // `end()` is a load, a store and a branch on the hot path, and #137's checklist requires
        // that to be measured rather than assumed.
        if (const uint64_t waited = backpressure_.end()) {
            OB_LOG_INFO("engine", "The pending queue has room again; %llu write(s) waited for it.",
                        static_cast<unsigned long long>(waited));
        }
        if (const uint64_t waited = wal_budget_wait_.end()) {
            OB_LOG_INFO("engine", "The WAL waiting for a sync is within its budget again; %llu "
                                  "write(s) waited for a sync.",
                        static_cast<unsigned long long>(waited));
        }
        return true;
    }

    request_flush();
    if (!queue_has_room()) {
        registry_.increment_counter("ob_writer_backpressure_waits_total");
        if (backpressure_.begin()) {
            OB_LOG_WARN("engine",
                        "A writer is waiting for room in the pending queue (%zu rows). The flush has "
                        "been asked to run now rather than at the next interval; the write is refused "
                        "if it does not free room within %lld s.",
                        queued_rows(),
                        static_cast<long long>(kBackpressureDeadline.count()));
        }
    } else {
        registry_.increment_counter("ob_writer_wal_budget_waits_total");
        if (wal_budget_wait_.begin()) {
            OB_LOG_WARN("engine",
                        "A writer is waiting for the WAL to reach the device: %.1f MiB is unsynced, "
                        "against a budget of %.1f MiB - about a second of the device's writing, by "
                        "the syncs measured so far, and %.1f MiB before the first. The flush has "
                        "been asked to run now; the write is refused if no room comes within %lld s.",
                        static_cast<double>(unsynced()) / 1048576.0,
                        static_cast<double>(sync_budget_.bytes()) / 1048576.0,
                        static_cast<double>(SyncBudget::Config{}.initial_bytes) / 1048576.0,
                        static_cast<long long>(kBackpressureDeadline.count()));
        }
    }

    const bool got_room = pending_cv_.wait_for(lock, kBackpressureDeadline, room);

    if (!got_room) {
        registry_.increment_counter("ob_writer_backpressure_refusals_total");
        OB_LOG_ERROR("engine", "%s",
                     room_refusal_reason(wal_sync_running_for(),
                                         wal_sync_bytes_.load(std::memory_order_relaxed)).c_str());
        return false;
    }
    // Deliberately not closed here: the waiter that gets room is still inside the episode, and
    // the line belongs to the write that finds the queue already drained. See the fast path.
    return true;
}

void Engine::flush_loop() {
    const auto interval = std::chrono::nanoseconds(flush_interval_ns_);
    while (!stop_flush_.load(std::memory_order_relaxed)) {
        // Interruptible wait. A plain sleep_for() here made close() block until
        // the current interval elapsed, because join() cannot interrupt a
        // sleeping thread: shutdown took up to flush_interval_ns_ for no reason,
        // and tests that open and close an Engine per case paid it every time.
        {
            std::unique_lock<std::mutex> lock(flush_stop_mtx_);
            const bool woken = flush_stop_cv_.wait_for(
                lock, interval,
                [this]() { return stop_flush_.load(std::memory_order_relaxed) ||
                                  flush_now_.load(std::memory_order_relaxed); });
            const bool stop_requested = stop_flush_.load(std::memory_order_relaxed);
            // Cleared **before** the tick, not after: a request that arrives while this tick runs
            // is about rows this tick may not have seen, so it has to cause the next one.
            if (woken && !stop_requested) flush_now_.store(false, std::memory_order_relaxed);
            if (stop_requested) {
                // close() performs the final drain, sync, segment flush and WAL
                // flush itself, so leaving now loses nothing.
                OB_LOG_DEBUG("engine", "flush_loop: stop requested, exiting");
                break;
            }
        }

        try {
            registry_.increment_counter("ob_flush_ticks_total");
            flush_tick();
            publish_decoded_columns();
            if (consecutive_flush_failures_ > 0) {
                OB_LOG_INFO("engine", "flush_loop: flushing again after %llu failed tick(s)",
                            static_cast<unsigned long long>(consecutive_flush_failures_));
                consecutive_flush_failures_ = 0;
            }
        } catch (const std::exception& e) {
            registry_.increment_counter("ob_flush_errors_total");
            ++consecutive_flush_failures_;
            // Loud once, then quiet: a disk that stays full would otherwise write this every
            // interval for the life of the process (#95's shape). The recovery line above is what
            // closes the episode, so silence here never means the problem went away.
            if (consecutive_flush_failures_ == 1) {
                OB_LOG_ERROR("engine", "flush_loop: this tick failed and the next one will be "
                                       "attempted: %s", e.what());
            } else {
                OB_LOG_DEBUG("engine", "flush_loop: tick failed again (%llu consecutive): %s",
                             static_cast<unsigned long long>(consecutive_flush_failures_),
                             e.what());
            }
        }
    }
}

void Engine::publish_counter_delta(const char* name, uint64_t total, uint64_t& published) {
    // A source that restarts is the case this exists for. `repl_client_` is constructed fresh on
    // every role change, so `total` can be *smaller* than what has already been published — and
    // then the whole of it is new, because the registry's counter keeps the history this object
    // no longer has. Reading it as "nothing happened" would freeze the metric exactly when a node
    // has become a replica and started catching up (#117).
    const uint64_t delta = counter_delta(total, published);
    published = total;
    if (delta > 0) {
        registry_.increment_counter(name, delta);
    }
}

void Engine::flush_tick() {
        // The whole tick is one flush, so a client FLUSH cannot interleave with it - and neither can
        // another tick, the publications below included: `flush_tick_for_test()` runs one on a test's
        // thread while the loop can run its own, which a mesh decision waiting for the copy of the
        // vector asks it to (#180 part D). Taken after them, it left the `published_*` totals to two
        // threads, which ThreadSanitizer reported as soon as a test did both.
        std::lock_guard<std::mutex> flush_lock(flush_mtx_);

        // Publish the failed syncs **first**, as a delta, because everything below this can throw.
        //
        // This was after the WAL sync at first, with a comment saying a tick that throws would
        // publish on the next one. That is true of a transient failure and false of the case that
        // matters: with `fsync` failing every time, every tick throws at the same line, so the
        // counter stayed at zero while the disk was reporting EIO on every write. The regression
        // test for #113 found it - the writes were correctly refused and the number an operator
        // reads was still flat.
        publish_counter_delta("ob_wal_fsync_errors_total", wal_.fsync_failures(),
                              published_fsync_failures_);

        // Two counters owned by objects with no registry of their own, published here because this
        // is the engine's periodic tick and both readings are cheap. The WAL's total counts every
        // record type, which is what makes it worth having beside `ob_inserts_total` rather than a
        // duplicate of it; the replica's is the number `STATUS` has always shown as `replayed=`
        // and that `/metrics` reported as a flat zero until now (#117).
        publish_counter_delta("ob_wal_records_written", wal_.records_written(),
                              published_wal_records_);

        // Read under `mtx_`, which is the discipline `stats()` uses for the same pointer — and
        // which the write side did not: `promote_to_primary()` released `mtx_` before
        // `repl_client_.reset()`. That was #122, and this publication is what made it fire.
        // `stats()` runs on a STATUS command or a scrape; this runs every flush interval, so the
        // race went from theoretical to reported by TSan in the integration battery, as a race on
        // `unique_ptr::reset` **and on `operator delete`** — a use-after-free window rather than a
        // torn pointer. It is fixed in the same change, because "filed rather than fixed" stops
        // being available once your own change makes a defect reachable.
        uint64_t replayed = 0;
        bool have_replica = false;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (repl_client_) {
                replayed = repl_client_->state().records_replayed;
                have_replica = true;
            }
        }
        if (have_replica) {
            publish_counter_delta("ob_repl_records_replayed", replayed,
                                  published_repl_replayed_);
        }

        // The checkpoint the last tick's background sync was for, if that sync is done (#190) -
        // here, before this tick's WAL sync ticket, so that the sync below covers it and retention
        // may follow it as it always has (#160).
        receive_seal_sync(/*wait=*/false);

        // Where the tick's time goes, on DEBUG (#165 part 2a): at the write ceiling the cycle is
        // what bounds a writer, and throughput alone does not say which of its phases grew.
        using TickClock = std::chrono::steady_clock;
        const auto tick_started = TickClock::now();
        const auto ms_since = [](TickClock::time_point from, TickClock::time_point to) {
            return std::chrono::duration<double, std::milli>(to - from).count();
        };
        size_t taken = 0;

        // Phase A: the WAL sync, and the rows it covers - both **outside** mtx_ (stage 5 of #151).
        // They were the longest things this tick did while holding the lock every writer needs:
        // on the m9g.xlarge the sync alone took 7.9 ms at p50 and 25.8 ms at worst, and a
        // pipelining writer's batch waited 21-30 ms at p99.9 once per tick; with only the sync
        // taken out, the drain of ~640k rows under the lock still held it for 11 ms at p99.9.
        //
        // Taken under mtx_: the ticket, and every row queued so far - so every row taken has its
        // record before the ticket's position, because a writer appends the record and queues the
        // row under one hold of mtx_. The sync is performed without it and accounted for under it
        // again; on a failure the rows go back in front of what was written meanwhile, because
        // draining them would move them out of the only place that still knows they were never
        // synced, and #112's boundary catches the throw, counts it and runs the next tick. The
        // drain runs without mtx_ too, giving each chunk back as soon as it is in its stores.
        WalPosition covered{};
        PendingQueue::Batch batch = take_pending_synced(
            "flush tick", "Engine: WAL sync failed during the flush tick", covered);
        taken = batch.rows();
        const auto synced = TickClock::now();
        // Said once, whichever of the two below begins it.
        const auto say_admission_began = [this](const char* what) {
            const auto m = admission_.last_slow_tick();
            OB_LOG_WARN("engine", "Writes arrive faster than the device takes them - %s took %.0f ms "
                                  "for %llu row(s), %.0f rows/s - so each batch now waits after it "
                                  "is written, at %.0f rows/s to begin with, rather than every "
                                  "writer stopping at a full pending queue",
                        what, std::chrono::duration<double, std::milli>(m.took).count(),
                        static_cast<unsigned long long>(m.rows), m.rows_per_s, admission_.rate());
        };
        // A sync that already took a slow tick's time says so now, before the drain lets go the
        // writers that waited for room (#190, step 8): from the drain to the tick's end they wrote
        // at full speed, and admission began against a queue about two-thirds full.
        if (admission_.on_slow_sync(taken, synced - tick_started) ==
            AdmissionController::Change::Began) {
            say_admission_began("a flush tick's WAL sync");
        }
        drain_batch(batch, covered, /*mtx_held=*/false);
        const auto drained = TickClock::now();

        // Phase B: segment I/O + merge, outside mtx_ so writers are not blocked. A failed segment
        // sync is counted and logged inside, and the tick goes on: the rows are merged and
        // readable, and retention below stays where it was until a restart (#160). What it seals
        // is its share: about what it drained (#165 part 2a, kSealRows) - and, while admission is
        // in force, the stores due by age that what it drained pays for (#190 step 9).
        age_seal_credit_.earn(admission_.active(), taken);
        flush_write_and_merge(/*seal_all=*/false, taken, /*claim_regardless=*/false,
                              /*sync_in_background=*/true, &age_seal_credit_);
        const auto sealed = TickClock::now();

        // Update gauge: WAL file index.
        registry_.set_gauge("ob_wal_file_index",
                            static_cast<int64_t>(wal_.current_file_index()));

        // WAL truncation and the TTL sweep: what may go is decided under mtx_, the deleting is done
        // without it (stage 5 of #151). An unlink of a 512 MB WAL file, or of every file of every
        // expired segment, is I/O no writer ever needed to wait for - and both only read what they
        // are handed: `truncate_before()` touches nothing of the writer but its directory's name,
        // and the combined store has its own lock, which queries take and writers do not. The WAL's
        // files are removed off this thread as well (#277): the next tick does not wait for them.
        uint32_t safe_truncate = 0;
        {
            TimedLock timed(mtx_, "flush tick: what retention may remove");

            // WAL truncation: only files the last synced drain is past, and that ALL replicas
            // have confirmed past, so lagging replicas can still catch up (Requirement 6.3).
            //
            // **The drain, not the log's end** (#159). Phase B ran without mtx_, so writers
            // appended while it did and their rows are queued, not in segments. A rotation in that
            // window left their records in a file before the current one, which this used to
            // delete - and a crash before the next tick then had neither the segment nor the
            // record. Files before the one the drain reached hold only records it drained.
            //
            // **And only what a checkpoint on the device vouches for** (#160): a record's WAL file
            // is deleted once the segment holding its rows is synced *and* the checkpoint saying so
            // is too. Either missing after a power cut, startup rebuilds those segments from the
            // WAL - so the records must still be there.
            //
            // Decided here and done below: a file this number allows cannot stop being allowed
            // after the lock is released, because the floor only rises and every file below it is
            // one no writer will write again - the writer is on the file the floor is at or later.
            // A file a rotation left and no tick has synced yet is at or above the floor for the
            // same reason (stage 5 of #151): the floor is a position some tick's sync covered.
            safe_truncate = retention_floor_.file_index;
            if (repl_mgr_) {
                for (const auto& r : repl_mgr_->replica_states()) {
                    safe_truncate = std::min(safe_truncate, r.confirmed_file);
                }
            }
            // And never the file the last whole vector is in (#189): the changes after it stand on it,
            // and it is the vector a restart reads. Every file's first vector is whole, but a file
            // whose rows moved no frontier - a peer's numbers held above a hole - gets none, and the
            // checkpoint after them is past the vector's file.
            safe_truncate = std::min(safe_truncate, vector_base_file_);
            // And never a file the WAL archive does not hold yet (#34): the archive is what a
            // restore to a moment after the last backup replays.
            if (wal_archiver_) {
                safe_truncate = std::min(safe_truncate, wal_archiver_->archived_before());
                rotate_for_the_archive_locked();
            }
        }
        if (safe_truncate > 0) {
            ask_wal_removal(safe_truncate);
        }
        if (wal_archiver_) publish_wal_archive_gauges();

        // TTL retention scan: delete expired segments periodically.
        //
        // Two clocks, one for each question (#163). **When** to sweep is the monotonic clock,
        // so a stepped wall clock does not stretch or shrink the interval. **What** has expired
        // is the wall clock, because segment times are event times: this read `steady_clock`
        // for both, so the cutoff was a count from boot compared with nanoseconds since 1970 -
        // on a machine up for less than the retention it wrapped past every timestamp and the
        // first sweep deleted everything, and on one up for longer nothing ever expired.
        // Not while a snapshot's pin is held (#165 part 2b): its manifest names files a sweep would
        // remove mid-transfer, which failed the transfer, and the replica started again. The sweep
        // runs at the first tick after the pin goes.
        if (ttl_config_.ttl_hours > 0 &&
            segment_file_pins_->load(std::memory_order_acquire) == 0) {
            const auto now = std::chrono::steady_clock::now();
            // Compared in whole seconds, so a large `--ttl-scan-interval-seconds` is a long
            // wait rather than a duration that overflows on its way to nanoseconds.
            const bool due =
                last_ttl_scan_ == std::chrono::steady_clock::time_point{} ||
                static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                          now - last_ttl_scan_)
                                          .count()) >= ttl_config_.scan_interval_seconds;
            if (due) {
                const uint64_t wall_now_ns = wall_clock_ns();
                const uint64_t cutoff_ns = ttl_cutoff_ns(wall_now_ns, ttl_config_.ttl_hours);
                auto [deleted, reclaimed] = combined_store_.delete_expired_segments(cutoff_ns);
                ttl_segments_deleted_.fetch_add(deleted, std::memory_order_relaxed);
                ttl_bytes_reclaimed_.fetch_add(reclaimed, std::memory_order_relaxed);
                last_ttl_scan_ = now;
                OB_LOG_DEBUG("retention",
                             "TTL sweep: %zu segment(s) and %zu byte(s) older than event time "
                             "%llu (the wall clock, %llu, minus %llu h)",
                             deleted, reclaimed, static_cast<unsigned long long>(cutoff_ns),
                             static_cast<unsigned long long>(wall_now_ns),
                             static_cast<unsigned long long>(ttl_config_.ttl_hours));
            }
        }
        // Merges, after retention (#165 part 2b): the step waits on no writer, and in a tick that
        // drained more than kSealRows rows - the write ceiling - it merges nothing new.
        const auto retained = TickClock::now();
        compaction_step(taken);

        // Not for a tick that took nothing: an idle node would say so ten times a second.
        if (taken > 0) {
            const auto finished = TickClock::now();
            OB_LOG_DEBUG("engine", "flush tick: %zu row(s) taken; WAL sync %.2f ms, drain %.2f ms, "
                                   "seals %.2f ms, retention %.2f ms, merges %.2f ms",
                         taken, ms_since(tick_started, synced), ms_since(synced, drained),
                         ms_since(drained, sealed), ms_since(sealed, retained),
                         ms_since(retained, finished));
        }
        // What this tick says about the device, for admission (#190 step 5): the rows it took from
        // the queue and how long taking them did - the sync, the drain and the seals.
        switch (admission_.on_tick(taken, TickClock::now() - tick_started)) {
            case AdmissionController::Change::Began:
                say_admission_began("a flush tick");
                break;
            case AdmissionController::Change::Ended:
                OB_LOG_INFO("engine", "Writes are taken at full speed again: %llu batch(es) waited for "
                                      "admission, %.1f ms in all",
                            static_cast<unsigned long long>(admission_.delayed_batches()),
                            std::chrono::duration<double, std::milli>(admission_.delayed_total()).count());
                break;
            case AdmissionController::Change::None:
                break;
        }
        registry_.set_gauge("ob_writer_admission_rate", static_cast<int64_t>(admission_.rate()));
        registry_.set_gauge("ob_wal_sync_budget_bytes",
                            fsync_policy_ == FsyncPolicy::INTERVAL
                                ? static_cast<int64_t>(sync_budget_.bytes()) : 0);

        // And said at WARN when a tick takes a second (#186): writers at the ceiling wait for the room
        // a tick frees in the pending queue - up to 3.4 s, measured, with every section this tick
        // holds the lock in short - and which phase it was is what an operator needs to know.
        if (const double total = ms_since(tick_started, TickClock::now()); total >= kSlowTickMs) {
            OB_LOG_WARN("engine", "A flush tick took %.0f ms for %zu row(s): WAL sync %.1f ms, drain "
                                  "%.1f ms, seals %.1f ms, retention %.1f ms, merges %.1f ms - writers "
                                  "at the ceiling wait for the room it frees",
                        total, taken, ms_since(tick_started, synced), ms_since(synced, drained),
                        ms_since(drained, sealed), ms_since(sealed, retained),
                        ms_since(retained, TickClock::now()));
        }
}


std::optional<std::chrono::steady_clock::duration> Engine::wal_sync_running_for() const {
    const auto began = wal_sync_started_.load(std::memory_order_relaxed);
    if (began == std::chrono::steady_clock::time_point{}) return std::nullopt;
    return std::chrono::steady_clock::now() - began;
}

std::string Engine::room_refusal_reason(
    std::optional<std::chrono::steady_clock::duration> sync_running_for, uint64_t sync_bytes) {
    char line[512];
    if (sync_running_for) {
        // Not "cannot make progress": the flush is syncing, at the device's rate. That sentence was
        // the one printed for every refusal at 5 MB/s, where nothing had failed (#190 step 9).
        std::snprintf(line, sizeof(line),
                      "No room came in %lld s, so this write is refused rather than accepted. The "
                      "flush's WAL sync has run for %.0f ms, writing back %.1f MiB: the device takes "
                      "the WAL slower than the writes arrive, and ob_wal_sync_budget_bytes is what a "
                      "sync may now have to write.",
                      static_cast<long long>(kBackpressureDeadline.count()),
                      std::chrono::duration<double, std::milli>(*sync_running_for).count(),
                      static_cast<double>(sync_bytes) / 1048576.0);
    } else {
        std::snprintf(line, sizeof(line),
                      "The pending queue did not free room in %lld s, so this write is refused "
                      "rather than accepted. The flush cannot make progress - a full disk or a "
                      "failing fsync is the usual reason, and ob_flush_errors_total and "
                      "ob_wal_fsync_errors_total say which.",
                      static_cast<long long>(kBackpressureDeadline.count()));
    }
    return line;
}

void Engine::note_sync_for_budget(uint64_t bytes, std::chrono::steady_clock::duration took) {
    // Whatever the policy: only `interval` lets the budget bind (`await_pending_room()`), and the
    // gauge says 0 under the others, so what a sync tells it there is read by nothing.
    const uint64_t before = sync_budget_.bytes();
    if (sync_budget_.on_sync(bytes, took) != SyncBudget::Change::None) {
        const uint64_t after = sync_budget_.bytes();
        OB_LOG_DEBUG("engine", "WAL sync budget %llu -> %llu byte(s) after a sync of %llu byte(s) in "
                               "%.1f ms",
                     static_cast<unsigned long long>(before), static_cast<unsigned long long>(after),
                     static_cast<unsigned long long>(bytes),
                     std::chrono::duration<double, std::milli>(took).count());
    }
    // No wake-up here: the drain that follows every caller's sync wakes the writers, a chunk at a
    // time, and one more would be a mechanism no test could tell from its absence.
}

Engine::PendingQueue::Batch Engine::take_pending_synced(const char* what, const char* failure,
                                                       WalPosition& covered,
                                                       const std::function<void()>& under_the_lock) {
    // Moved here from the flush tick (#190), where it had been since #151, so that FLUSH and a
    // snapshot's cut - which synced under the engine's lock, 759 ms of a backup cut's 779 measured -
    // take the rows and settle the sync the one way. The rows go back to the queue on a failed sync:
    // draining them would move them out of the only place that still knows they were never synced.
    const std::string taking   = std::string(what) + ": the WAL sync ticket and the rows it covers";
    const std::string settling = std::string(what) + ": completing the WAL sync";
    WALWriter::SyncTicket ticket;
    PendingQueue::Batch batch;
    {
        TimedLock timed(mtx_, taking.c_str());
        auto prepared = wal_.prepare_sync();
        ticket = std::move(prepared.first);
        if (prepared.second != 0) {
            // The duplicate could not be made and the sync ran under the lock, and failed.
            throw std::runtime_error(failure);
        }
        batch = pending_rows_.take_all();
        detached_rows_.store(batch.rows(), std::memory_order_relaxed);
        wal_sync_bytes_.store(ticket.bytes() - wal_.bytes_synced(), std::memory_order_relaxed);
        if (under_the_lock) under_the_lock();
        if (!ticket.owed()) {
            // Nothing to sync - `every` has synced each run, `none` never does, or nothing was
            // written - and the floor moves here too (#160): nothing owed means the log is
            // synced to its end, under `every` by the last write's own sync, which is this
            // path's ordinary case once writes are flowing, since each one resets the count a
            // checkpoint left. Without this, retention under `every` never moved at all.
            note_wal_synced();
        }
    }
    // In flight from here, for a refusal to say so (#190 step 9) - the test hook included, since a
    // test holds the sync there.
    if (ticket.owed()) wal_sync_started_.store(std::chrono::steady_clock::now(), std::memory_order_relaxed);
    if (while_syncing_wal_for_test_) while_syncing_wal_for_test_();
    if (ticket.owed()) {
        // The sync alone is what the budget measures: the device's time for these bytes.
        const auto sync_began = std::chrono::steady_clock::now();
        const int sync_err = wal_.perform_sync(ticket);
        const auto sync_took = std::chrono::steady_clock::now() - sync_began;
        wal_sync_started_.store({}, std::memory_order_relaxed);
        TimedLock timed(mtx_, settling.c_str());
        const uint64_t covered_bytes = wal_.complete_sync(ticket, sync_err);
        if (sync_err != 0) {
            detached_rows_.store(0, std::memory_order_relaxed);
            pending_rows_.put_back_front(std::move(batch));
            throw std::runtime_error(failure);
        }
        // The floor follows the checkpoint this sync covered (#160): it was appended before this
        // ticket's position, and no checkpoint is appended while the caller holds `flush_mtx_`.
        note_wal_synced();
        note_sync_for_budget(covered_bytes, sync_took);
    }
    covered = ticket.position();
    return batch;
}

void Engine::flush_drain_pending() {
    // Phase A: drain pending_rows_ into per-symbol columnar stores.
    // Must be called with mtx_ held, straight after a `wal_.sync()` under the same hold.
    //
    // The WAL position is read once, here, and stamped into every store this drain touches. It is
    // exact: `wal_.sync()` has just run and every row about to be appended came from a record at or
    // before this point, so a segment closed from these rows covers that symbol's WAL up to here.
    // That is the fact replay needs, and the reason it no longer has to guess from timestamps
    // (#63).
    PendingQueue::Batch batch = pending_rows_.take_all();
    detached_rows_.store(batch.rows(), std::memory_order_relaxed);
    drain_batch(batch, wal_.current_position(), /*mtx_held=*/true);
}

namespace {

/// The rows of a run of pending rows, as an iterator `vector::insert()` takes (#284): the drain's block grows by
/// them, each constructed where it stays. A template, so that the drain instantiates it with the engine's own
/// pending row.
template <typename Pending>
class RowsOf {
public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type        = SnapshotRow;
    using difference_type   = std::ptrdiff_t;
    using pointer           = const SnapshotRow*;
    using reference         = const SnapshotRow&;

    RowsOf() = default;
    explicit RowsOf(const Pending* p) : p_(p) {}

    reference operator*() const { return p_->row; }
    pointer operator->() const { return &p_->row; }
    reference operator[](difference_type n) const { return p_[n].row; }
    RowsOf& operator++() { ++p_; return *this; }
    RowsOf operator++(int) { RowsOf was = *this; ++p_; return was; }
    RowsOf& operator--() { --p_; return *this; }
    RowsOf operator--(int) { RowsOf was = *this; --p_; return was; }
    RowsOf& operator+=(difference_type n) { p_ += n; return *this; }
    RowsOf& operator-=(difference_type n) { p_ -= n; return *this; }
    friend RowsOf operator+(RowsOf i, difference_type n) { return i += n; }
    friend RowsOf operator+(difference_type n, RowsOf i) { return i += n; }
    friend RowsOf operator-(RowsOf i, difference_type n) { return i -= n; }
    friend difference_type operator-(const RowsOf& a, const RowsOf& b) { return a.p_ - b.p_; }
    friend bool operator==(const RowsOf& a, const RowsOf& b) { return a.p_ == b.p_; }
    friend auto operator<=>(const RowsOf& a, const RowsOf& b) { return a.p_ <=> b.p_; }

private:
    const Pending* p_{nullptr};
};

}  // namespace

void Engine::drain_batch(PendingQueue::Batch& batch, WalPosition covered, bool mtx_held) {
    // `covered` is what `flush_drain_pending()` explains: a position every row here has its record
    // at or before, and that a sync has reached. From the flush tick it is the sync ticket's
    // position rather than the current one, because the tick synced without the lock and the log
    // may have moved on since - by exactly the records whose rows are still in `pending_rows_`.
    // mtx_ for a moment, unless the caller holds it for all of this.
    const auto under_mtx = [&](auto&& step) {
        if (mtx_held) {
            step();
        } else {
            TimedLock timed(mtx_, "flush tick: a step of the drain");
            step();
        }
    };

    // Where the records of the rows taken now begin: the last drain that finished, not the ticket of
    // the tick before - a failed drain or WAL sync put its rows back, and their records are before
    // that ticket (#165 part 2a). What the blocks below may not let a checkpoint claim.
    WalPosition wal_from{};
    under_mtx([&] { wal_from = drained_up_to_; });

    // The rows go to one block per store, published when the drain is done - or when it stops,
    // because the rows it took are out of the queue either way (#165 part 2a). A tick used to append
    // them to the store and write a segment of each; the seal does that now, when a store is due.
    //
    // A block's range is collected with its rows rather than in a second walk over them, and a
    // store's block is reserved to the size of its last one. Measured before both, at four
    // pipelining connections on the m9g.xlarge: the flush thread took 26% more CPU than when the
    // drain appended straight into the stores (medians of five rounds), and the second walk alone
    // was 0.6-0.7% of the server's CPU samples.
    struct Collected {
        ColumnarStore* store;
        std::vector<SnapshotRow> rows;
        uint64_t min_ts_ns;
        uint64_t max_ts_ns;
        uint64_t max_own_seq;   ///< the highest number of a row this node wrote (#184); 0 for none
        bool all_own;           ///< and whether every row is one
    };
    std::vector<Collected> drained;
    std::unordered_map<ColumnarStore*, size_t> slot_of;
    // The slot of each name's store, found once a drain (#275): a name stands for one pair, and a pair's
    // store cannot change while this drain holds `flush_mtx_`. Two names under one store key share it.
    std::unordered_map<const RowName*, size_t> slot_of_name;
    const auto publish = [&] {
        std::vector<std::shared_ptr<const RowBlock>> blocks;
        blocks.reserve(drained.size());
        const auto now = std::chrono::steady_clock::now();
        size_t rows = 0;
        for (Collected& c : drained) {
            ColumnarStore* st = c.store;
            if (c.rows.empty()) {
                block_rows_pool_->give_back(std::move(c.rows));
                continue;
            }
            block_rows_hint_[st] = c.rows.size();
            // A store that was busy and is quiet now got a reservation it does not need, which the
            // block would hold until its seal: its rows are copied into one that fits - few, because
            // there are few - and the big one goes back to the pool.
            if (c.rows.capacity() > 2 * c.rows.size() + 1024) {
                std::vector<SnapshotRow> fitted(c.rows.begin(), c.rows.end());
                block_rows_pool_->give_back(std::move(c.rows));
                c.rows = std::move(fitted);
            }
            auto block = RowBlock::make(st->symbol(), st->exchange(), std::move(c.rows),
                                        c.min_ts_ns, c.max_ts_ns, block_rows_pool_, c.max_own_seq,
                                        c.all_own);
            if (!block) continue;
            Unsealed& u = unsealed_[st];
            u.rows += block->rows.size();
            rows += block->rows.size();
            u.blocks.push_back(UnsealedBlock{block, wal_from, covered, now});
            blocks.push_back(std::move(block));
        }
        drained.clear();
        slot_of.clear();
        slot_of_name.clear();
        unsealed_rows_.fetch_add(rows, std::memory_order_relaxed);
        combined_store_.publish_blocks(blocks);
    };

    // The store is resolved per **run of one pair**, not per row. Pending rows arrive an update at a
    // time and an update is one pair's levels, so consecutive rows almost always share a pair - and
    // `get_or_create_store()` builds `symbol + "." + exchange` and hashes it on every call. Measured
    // before this: `get_or_create_store` was **5.06%** of the server's CPU under a pipelining
    // client, all of it inside this loop, for a lookup whose answer had just been computed. Same
    // shape as #66, which found the write path building one symbol key four times.
    //
    // A run is the rows of one name, compared by pointer (#270), and it goes on across chunks: a
    // name is not in a chunk. Until then a row carried two strings, the run compared both of them on
    // every row, and it started again at each chunk because the strings it pointed at were cleared
    // with their chunk.
    // A store's block is reserved to the rows of its last one, an eighth more, scaled by the rows this
    // drain took against the last (#281). A block that outgrows its buffer copies every row it holds into
    // one twice as big - a tenth of drain_batch()'s samples on the m8a.xlarge under #190's ingest - and a
    // tick takes whatever was queued when it woke, so one take is larger than the last as often as not.
    const size_t batch_rows = batch.rows();
    // Both a block and a take are at most the pending queue's ceiling, a million rows, so the product
    // fits; and no block of this drain holds more rows than it took.
    const auto reserve_for = [&](size_t last_block) -> size_t {
        if (last_block == 0) return 0;
        const size_t want = last_block + last_block / 8;
        const size_t scaled = last_drain_rows_ == 0 ? want : want * batch_rows / last_drain_rows_;
        return std::clamp<size_t>(scaled, 1, std::max<size_t>(batch_rows, 1));
    };
    const RowName* run_name = nullptr;
    Collected* current      = nullptr;
    size_t appended = 0;
    for (size_t k = 0; k < batch.chunks.size(); ++k) {
        PendingQueue::Chunk& chunk = *batch.chunks[k];
        const size_t rows_here = chunk.size();
        try {
            const PendingRow* const rows = chunk.rows.data();
            const size_t end = chunk.rows.size();
            while (chunk.first < end) {
                const PendingRow& head = rows[chunk.first];
                if (head.name != run_name) {
                    // A run of another name: its slot, looked up in the stores only the first time this
                    // drain meets the name (#275). get_or_create_store() builds `symbol.exchange` and
                    // hashes it, and every run - a few updates of one pair under #190's ingest - paid for
                    // that again.
                    const auto known = slot_of_name.find(head.name);
                    size_t slot = 0;
                    if (known != slot_of_name.end()) {
                        slot = known->second;
                    } else {
                        ColumnarStore* store = &get_or_create_store(head.name->symbol, head.name->exchange, mtx_held);
                        auto [at, fresh] = slot_of.try_emplace(store, drained.size());
                        if (fresh) {
                            const auto hint = block_rows_hint_.find(store);
                            drained.push_back(Collected{
                                store,
                                block_rows_pool_->take(reserve_for(hint == block_rows_hint_.end() ? 0 : hint->second)),
                                head.row.timestamp_ns, head.row.timestamp_ns, 0, true});
                        }
                        slot = at->second;
                        slot_of_name.emplace(head.name, slot);
                    }
                    run_name = head.name;
                    current = &drained[slot];
                }
                // The run's rows in this chunk, taken in one step (#281). A push_back() a row loaded
                // and stored the block's end, its range and its flags through `current` - the char
                // members of the row it copied keeping the compiler from holding any of them in a
                // register - and that was most of drain_batch()'s samples under #190's ingest. Here the
                // block grows once a run and the range and flags are counted in locals. A throw leaves
                // `chunk.first` at the run's first row, which is not taken, as a throw on any of its rows
                // did.
                const PendingRow* const from = rows + chunk.first;
                size_t n = 1;
                while (chunk.first + n < end && from[n].name == run_name) ++n;
                // Inserted rather than resized and written (#284): resize() zeroed the rows first, and on the
                // m9g.xlarge glibc zeroes with its generic memset.
                std::vector<SnapshotRow>& out = current->rows;
                out.insert(out.end(), RowsOf<PendingRow>(from), RowsOf<PendingRow>(from + n));
                uint64_t lo      = current->min_ts_ns;
                uint64_t hi      = current->max_ts_ns;
                uint64_t own_max = current->max_own_seq;
                bool all_own     = current->all_own;
                for (size_t i = 0; i < n; ++i) {
                    const PendingRow& pr = from[i];
                    lo = std::min(lo, pr.row.timestamp_ns);
                    hi = std::max(hi, pr.row.timestamp_ns);
                    if (pr.own) {
                        own_max = std::max(own_max, pr.row.sequence_number);
                    } else {
                        all_own = false;
                    }
                }
                current->min_ts_ns   = lo;
                current->max_ts_ns   = hi;
                current->max_own_seq = own_max;
                current->all_own     = all_own;
                appended += n;
                chunk.first += n;
            }
        } catch (...) {
            // Since #165 part 2a a drain writes nothing - rows go to blocks, and a seal writes - so
            // what can throw here is a store's creation or a row's copy, both allocations. The rows
            // before this one are taken, so they are published and leave the queue: left there, the
            // next drain would take them a second time, into storage that never removes a row. The
            // one that threw was not taken, and `chunk.first` still points at it, so it is first in
            // line with the rest of this batch behind it, in front of whatever was queued
            // meanwhile. No drain position is recorded, so no checkpoint claims any of it (#159).
            publish();
            size_t back = 0;
            under_mtx([&] {
                PendingQueue::Batch rest;
                for (size_t r = k; r < batch.chunks.size(); ++r) {
                    rest.chunks.push_back(std::move(batch.chunks[r]));
                }
                back = rest.rows();
                detached_rows_.store(0, std::memory_order_relaxed);
                pending_rows_.put_back_front(std::move(rest));
                registry_.set_gauge("ob_pending_rows", static_cast<int64_t>(queued_rows()));
            });
            batch.chunks.clear();
            pending_cv_.notify_all();
            OB_LOG_WARN("engine", "drain stopped after %zu row(s): %zu stay queued for the next flush",
                        appended, back);
            throw;
        }

        // Cleared, given back and released from the ceiling, all without mtx_ - the spare chunks have
        // a lock of their own. Clearing destroyed 4096 rows, two strings each, until #270; a row
        // owns nothing now, so it destroys none.
        // Taking mtx_ here instead starved the drain at four pipelining connections: ~250
        // acquisitions a tick, each behind every writer, and 10.6 -> 9.0 M levels/s (m9g.xlarge).
        // Given back **before** it leaves the ceiling, so a writer the release lets on finds the
        // chunk spare rather than allocating one. The notification is not under mtx_, so a writer
        // between its check of the room and its wait can miss it - and is woken by the next
        // chunk's, or by the last one below, which is sent after taking mtx_.
        chunk.rows.clear();
        PendingQueue::ChunkPtr surplus = pending_rows_.give_back(std::move(batch.chunks[k]));
        detached_rows_.fetch_sub(rows_here, std::memory_order_relaxed);
        if (!mtx_held) pending_cv_.notify_all();
        // A chunk beyond what the queue keeps is freed here, at the end of this iteration.
    }
    batch.chunks.clear();
    publish();
    // What the next drain scales its blocks' reservations by (#281). A drain that threw left the last.
    last_drain_rows_ = appended;
    OB_LOG_DEBUG("engine", "drained %zu row(s) of the %zu taken into %zu block(s)", appended, batch_rows,
                 slot_of.size());

    // And kept for what this flush will say it covered once its segments are written (#159): the
    // checkpoint must claim these rows and nothing appended after them, and the WAL files before
    // this one are the only ones whose records are all in this drain. Set only once the drain is
    // complete, so a drain that throws part-way leaves the previous, smaller claim standing. And
    // claimed only once no block holds them (#165 part 2a) - `claim_locked()`.
    under_mtx([&] {
        drained_up_to_ = covered;
        registry_.set_gauge("ob_pending_rows", static_cast<int64_t>(queued_rows()));
    });

    // Wake up any writers blocked on backpressure.
    pending_cv_.notify_all();
}

std::vector<Engine::SealPick> Engine::pick_seals(const std::vector<SealCandidate>& candidates,
                                                 std::chrono::steady_clock::time_point now,
                                                 bool seal_all, size_t drained_rows,
                                                 size_t by_age_limit) {
    std::vector<SealPick> picks;
    if (seal_all) {
        for (size_t i = 0; i < candidates.size(); ++i) picks.push_back(SealPick{i, SealReason::kAll});
        return picks;
    }
    size_t left = 0;
    for (const auto& c : candidates) left += c.rows;
    // A quarter more than it drained, so a backlog drains rather than lasting (see kSealRows);
    // kNoRowLimit is left alone rather than overflowed.
    const size_t share = drained_rows > kNoRowLimit / 2
                             ? kNoRowLimit
                             : std::max(kSealRows, drained_rows + drained_rows / 4);
    std::vector<bool> taken(candidates.size(), false);
    size_t picked_rows = 0;
    size_t picked_by_age = 0;
    const auto take = [&](size_t i, SealReason why) {
        picks.push_back(SealPick{i, why});
        taken[i] = true;
        left -= std::min(left, candidates[i].rows);
        picked_rows += candidates[i].rows;
        if (why == SealReason::kAge) ++picked_by_age;
    };

    // Over the budget: the stores holding the most rows first, oldest first among equals, past the
    // per-tick limit, until the rest are under it - memory is what the budget bounds. Taken oldest
    // first, as this was, a node of a few hot stores and thousands of one-row ones sealed 2 977
    // stores in one tick to free 573 156 rows, 2 976 of them a row each: eight files a segment,
    // nearly twenty-four thousand for the device to take at once, and a WAL sync of 4.3 s behind
    // them (#205).
    if (left > kUnsealedRowsBudget) {
        std::vector<size_t> by_size(candidates.size());
        for (size_t i = 0; i < by_size.size(); ++i) by_size[i] = i;
        std::stable_sort(by_size.begin(), by_size.end(),
                         [&](size_t a, size_t b) { return candidates[a].rows > candidates[b].rows; });
        for (const size_t i : by_size) {
            if (left <= kUnsealedRowsBudget) break;
            const SealCandidate& c = candidates[i];
            take(i, c.rows >= kSealRows ? SealReason::kRows
                    : now - c.oldest >= kSealAge ? SealReason::kAge
                    : SealReason::kBudget);
        }
    }

    // Then what is due, within the tick's share: the stores due by rows first, which hold the
    // memory, and then those due by age, each oldest first. Oldest first across both, the stores
    // due by age took the per-tick limit whenever there were enough of them - 64 stores of a row
    // each, tick after tick - while the stores due by rows waited behind it and the unsealed rows
    // grew to the budget (#205).
    for (const bool due_by_rows : {true, false}) {
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (picks.size() >= kSealsPerTick) break;
            // What the rows drained paid for (AgeSealCredit), the budget's among them.
            if (!due_by_rows && picked_by_age >= by_age_limit) break;
            if (taken[i]) continue;
            const SealCandidate& c = candidates[i];
            const bool due = due_by_rows ? c.rows >= kSealRows
                                         : c.rows < kSealRows && now - c.oldest >= kSealAge;
            if (!due) continue;
            // The tick's share (see kSealRows): a due store after the first waits for a later tick
            // if it would take the rows picked past it.
            if (!picks.empty() && picked_rows + c.rows > share) continue;
            take(i, due_by_rows ? SealReason::kRows : SealReason::kAge);
        }
    }
    // In the candidates' order, oldest first, as the seals are made.
    std::sort(picks.begin(), picks.end(),
              [](const SealPick& a, const SealPick& b) { return a.index < b.index; });
    return picks;
}

void Engine::AgeSealCredit::earn(bool device_bound, size_t drained_rows) {
    device_bound_ = device_bound;
    // Full while the device keeps up, so that the first tick it does not may still seal a tick's
    // worth; what a tick drains past what the credit holds is not kept.
    rows_ = device_bound ? std::min(kFull, rows_ + std::min(drained_rows, kFull)) : kFull;
}

size_t Engine::AgeSealCredit::allowance() const {
    return device_bound_ ? rows_ / kRowsPerAgeSeal : kSealsPerTick;
}

void Engine::AgeSealCredit::spend(size_t n) {
    if (device_bound_) rows_ -= std::min(rows_, n * kRowsPerAgeSeal);
}

std::vector<Engine::Seal> Engine::choose_seals(bool seal_all, ColumnarStore* only,
                                               size_t drained_rows, AgeSealCredit* credit) {
    // Oldest first: the order a budget and a per-tick limit take them in.
    std::vector<std::pair<std::chrono::steady_clock::time_point, ColumnarStore*>> by_age;
    by_age.reserve(unsealed_.size());
    for (const auto& [store, u] : unsealed_) {
        if (u.blocks.empty()) continue;
        if (only != nullptr && store != only) continue;
        by_age.emplace_back(u.blocks.front().published, store);
    }
    std::sort(by_age.begin(), by_age.end());
    std::vector<SealCandidate> candidates;
    candidates.reserve(by_age.size());
    for (const auto& [oldest, store] : by_age) {
        candidates.push_back(SealCandidate{unsealed_.at(store).rows, oldest});
    }

    const auto now = std::chrono::steady_clock::now();
    const size_t by_age_limit = credit != nullptr ? credit->allowance() : kSealsPerTick;
    const auto picks = pick_seals(candidates, now, seal_all || only != nullptr, drained_rows,
                                  by_age_limit);
    std::vector<Seal> seals;
    seals.reserve(picks.size());
    size_t by_rows = 0, by_age_count = 0, by_budget = 0, sealed_rows = 0;
    for (const SealPick& p : picks) {
        ColumnarStore* store = by_age[p.index].second;
        const Unsealed& u = unsealed_.at(store);
        seals.push_back(Seal{store, u.blocks.size(), u.rows, {}, {}});
        sealed_rows += u.rows;
        if (p.why == SealReason::kRows) ++by_rows;
        if (p.why == SealReason::kAge) ++by_age_count;
        if (p.why == SealReason::kBudget) ++by_budget;
    }
    if (credit != nullptr) credit->spend(by_age_count);

    if (!seal_all && only == nullptr) {
        const size_t total = unsealed_rows_.load(std::memory_order_relaxed);
        size_t candidate_rows = 0;
        for (const SealCandidate& c : candidates) candidate_rows += c.rows;
        // Over the budget whatever made the stores due: this line used to wait for a store sealed
        // only because of it, and so said nothing of the tick that sealed 2 977 stores past the
        // per-tick limit, every one of them due by age (#205).
        if (candidate_rows > kUnsealedRowsBudget) {
            if (unsealed_budget_episode_.begin()) {
                OB_LOG_INFO("engine", "%zu unsealed row(s) are over the budget of %zu, so the largest "
                                      "stores are sealed past the per-tick limit until the rest are "
                                      "under it: %zu store(s), %zu row(s) this tick, %zu of them not "
                                      "yet due",
                            candidate_rows, kUnsealedRowsBudget, seals.size(), sealed_rows, by_budget);
            }
        } else if (const uint64_t ticks = unsealed_budget_episode_.end()) {
            OB_LOG_INFO("engine", "unsealed rows back under the budget after %llu tick(s)",
                        static_cast<unsigned long long>(ticks));
        }
        // Due and left for a later tick's share: what the row limit spread.
        size_t due = 0;
        for (const SealCandidate& c : candidates) {
            if (c.rows >= kSealRows || now - c.oldest >= kSealAge) ++due;
        }
        const size_t deferred = due - std::min(due, by_rows + by_age_count);
        if (!seals.empty() || deferred > 0) {
            OB_LOG_DEBUG("engine", "sealing %zu store(s): %zu by rows, %zu by age, %zu by the budget; "
                                   "%zu due store(s) wait past this tick's share of %zu row(s) and "
                                   "%zu seal(s) by age; %zu of %zu unsealed row(s) stay in memory",
                         seals.size(), by_rows, by_age_count, by_budget, deferred,
                         std::max(kSealRows, drained_rows), by_age_limit,
                         total - std::min(total, sealed_rows), total);
        }
    }
    return seals;
}

std::exception_ptr Engine::write_seals(std::vector<Seal>& seals, bool with_summaries) {
    if (while_sealing_for_test_ && !seals.empty()) while_sealing_for_test_();
    std::exception_ptr failure;
    std::vector<Seal> written;
    written.reserve(seals.size());
    // One epoch per call that writes anything (#165 part 2a), here rather than at each of the three
    // callers, so a fourth cannot seal without one.
    const uint64_t epoch = seals.empty() ? seal_epoch_ : ++seal_epoch_;
    for (Seal& s : seals) {
        const Unsealed& u = unsealed_.at(s.store);
        const WalPosition to = u.blocks[s.count - 1].wal_to;
        bool lent = false;
        try {
            // The position every row of these blocks has its record before, set before the first
            // append because a rollover inside it writes a segment too; and the epoch, likewise.
            s.store->set_wal_position(wal_identity_, to.file_index, static_cast<uint64_t>(to.offset));
            s.store->set_seal_epoch(epoch);
            // The one set of column buffers every seal writes through, lent for this one and taken
            // back after it: a store with no seal under way holds none.
            s.store->swap_buffers(seal_buffers_);
            lent = true;
            s.store->reserve_rows(s.rows);
            for (size_t i = 0; i < s.count; ++i) s.store->append_block(*u.blocks[i].block);
            auto meta = s.store->flush_segment();
            // Segments a rollover closed first: append() has no reference to the query index, so it
            // parks their metas here. Left uncollected, those rows are on disk and invisible.
            s.metas = s.store->take_rolled_segments();
            if (meta.has_value()) s.metas.push_back(std::move(meta.value()));
            s.store->swap_buffers(seal_buffers_);
            lent = false;
            // The blocks of a seal that makes a summary due, kept until write_book_summaries() composes it
            // from their rows (#286) - a few milliseconds past the merge that would have let them go - so
            // the summary does not read the segment back. After the background sync is asked, as the
            // composition was before: it runs while the sync does.
            if (with_summaries && s.metas.size() == 1 && summary_due_after(s)) {
                s.sealed.reserve(s.count);
                for (size_t i = 0; i < s.count; ++i) s.sealed.push_back(u.blocks[i].block);
            }
            written.push_back(std::move(s));
        } catch (const std::exception& e) {
            s.store->abandon_active();
            if (lent) s.store->swap_buffers(seal_buffers_);
            OB_LOG_WARN("engine", "segment for %s.%s not written, its %zu row(s) stay in %zu "
                                  "unsealed block(s) for the next seal: %s",
                        s.store->symbol().c_str(), s.store->exchange().c_str(), s.rows, s.count,
                        e.what());
            if (!failure) failure = std::current_exception();
        }
    }
    seals = std::move(written);
    return failure;
}

size_t Engine::merge_seals_locked(const std::vector<Seal>& seals) {
    size_t refused = 0;
    size_t rows = 0;
    const auto now = std::chrono::steady_clock::now();
    for (const Seal& s : seals) {
        refused += combined_store_.seal_blocks(s.store->symbol(), s.store->exchange(), s.count,
                                               s.metas);
        // Each segment written is looked at by the next tick's merges (#165 part 2b).
        for (const SegmentMeta& meta : s.metas) {
            note_segment_for_compaction(meta, now, /*arrived=*/true);
        }
        auto it = unsealed_.find(s.store);
        if (it == unsealed_.end()) continue;
        for (size_t i = 0; i < s.count && !it->second.blocks.empty(); ++i) {
            const size_t n = it->second.blocks.front().block->rows.size();
            it->second.rows -= std::min(n, it->second.rows);
            rows += n;
            it->second.blocks.pop_front();
        }
        if (it->second.blocks.empty()) unsealed_.erase(it);
    }
    unsealed_rows_.fetch_sub(std::min(rows, unsealed_rows_.load(std::memory_order_relaxed)),
                             std::memory_order_relaxed);
    if (!seals.empty()) registry_.increment_counter("ob_seals_total", seals.size());
    registry_.set_gauge("ob_unsealed_rows",
                        static_cast<int64_t>(unsealed_rows_.load(std::memory_order_relaxed)));
    return refused;
}

WalPosition Engine::claim_locked() const {
    WalPosition claim = drained_up_to_;
    for (const auto& [store, u] : unsealed_) {
        if (!u.blocks.empty() && wal_position_before(u.blocks.front().wal_from, claim)) {
            claim = u.blocks.front().wal_from;
        }
    }
    return claim;
}

void Engine::drop_unsealed_locked() {
    unsealed_.clear();
    block_rows_hint_.clear();   // keyed by the stores these paths are about to destroy
    unsealed_rows_.store(0, std::memory_order_relaxed);
    combined_store_.drop_blocks();
    registry_.set_gauge("ob_unsealed_rows", 0);
}

void Engine::age_unsealed_blocks_for_test(std::chrono::steady_clock::duration by) {
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    size_t blocks = 0;
    for (auto& entry : unsealed_) {
        for (UnsealedBlock& b : entry.second.blocks) {
            b.published -= by;
            ++blocks;
        }
    }
    OB_LOG_DEBUG("engine", "test: %zu unsealed block(s) of %zu store(s) aged by %.0f ms", blocks,
                 unsealed_.size(), std::chrono::duration<double, std::milli>(by).count());
}

int Engine::flush_write_and_merge(bool seal_all, size_t drained_rows, bool claim_regardless,
                                  bool sync_in_background, AgeSealCredit* credit) {
    // Phase B: flush segments to disk and merge into combined_store_.
    // Caller holds flush_mtx_. Runs WITHOUT mtx_ (except the brief merge at the end)
    // so that disk I/O does not block writers.

    // The stores to seal come from `unsealed_`, keyed by the store: its pointers stay valid because
    // every mutator of stores_ holds flush_mtx_, which this caller holds too, and clears it with them.
    // What is due, or everything for FLUSH, close() and a snapshot (#165 part 2a). A store whose
    // segment cannot be written keeps its blocks for the next seal, and the others are written and
    // merged anyway (#160): stopping at the first failure left the segments already written on disk
    // and out of the index, so their rows vanished from every query until a restart found them.
    using SealClock = std::chrono::steady_clock;
    const auto started = SealClock::now();
    std::vector<Seal> seals = choose_seals(seal_all, nullptr, drained_rows, credit);
    const std::exception_ptr write_failure = write_seals(seals, /*with_summaries=*/true);
    const auto written = SealClock::now();

    if (seals.empty() && !claim_regardless) {
        TimedLock timed(mtx_, "flush tick: no seal - gauges and the vector copy");
        registry_.set_gauge("ob_unsealed_rows",
                            static_cast<int64_t>(unsealed_rows_.load(std::memory_order_relaxed)));
        // What the mesh compares a returning peer against, fresh at every tick rather than at every
        // seal (#180): a tick that seals nothing writes no checkpoint, and since part 2a of #165 most
        // ticks seal nothing, so a peer back within the seal interval was judged to hold the writes
        // it missed - 238 of 2 100 rows three seconds after it reconnected.
        update_version_vector_cache();
        if (write_failure) std::rethrow_exception(write_failure);
        return 0;
    }

    // The segments reach the device before anything claims them (#160), and without mtx_, so the
    // writers are not waiting on a sync that is not theirs. One syncfs() rather than an fsync per
    // file: measured on the m9g.xlarge, a file each - eight per symbol, its directory and the
    // parent - took a tick of 100 ms to 250 at sixteen symbols, while one syncfs() cost 16-60 ms
    // however many symbols the tick wrote. Not when a write failed: no checkpoint can claim a
    // flush that did not write all it drained, so there is nothing for the sync to vouch for.
    // In the background from a tick (#190): the segments are merged now and readable, and the sync
    // and the checkpoint are seal_sync_loop()'s and the next tick's. Not under `none`, whose sync is
    // nothing, and not after a failed write, which has nothing for a sync to vouch for.
    const bool background =
        sync_in_background && !write_failure && fsync_policy_ != FsyncPolicy::NONE;
    const int sync_err = write_failure || background ? 0 : sync_segments();
    const auto synced = SealClock::now();
    size_t sealed_rows = 0;
    for (const Seal& s : seals) sealed_rows += s.rows;
    std::optional<SealSyncClaim> ask;

    {
        TimedLock timed(mtx_, "flush tick: merging the seals, the checkpoint and the vector");
        const size_t refused = merge_seals_locked(seals);
        if (refused > 0) {
            segment_merge_refused_.fetch_add(refused, std::memory_order_relaxed);
            registry_.set_gauge("ob_segment_merge_refused",
                                static_cast<int64_t>(
                                    segment_merge_refused_.load(std::memory_order_relaxed)));
        }

        // Update gauge: segment count after merge.
        publish_segment_count();

        // Record how far the WAL is durable in segments, so the next open() does not replay it.
        // Appended AFTER the segments are on the device, never before: a checkpoint that claims
        // more than is durable turns a crash into data loss, while one that claims less only costs
        // a replay that the per-symbol positions in replay_wal_tail() filter - as long as nothing
        // waits in a block. With blocks waiting, claiming less is not enough on its own: which
        // segments are durable is the seal epoch's to say (#165 part 2a, below).
        //
        // **How far is the drain's position, not this record's** (#159). The segment I/O above
        // ran without mtx_, so writers appended while it did, and their rows are still queued -
        // this record comes after their records in the log. It said "everything before me" until
        // #159, and a crash before the next flush then lost every row written during the segment
        // I/O: answered `OK`, under every fsync policy.
        //
        // **And only once the sync above succeeded** (#160). Segment files were never synced, so a
        // power cut after a flush brought back all eight of a segment's files empty under a
        // checkpoint that claimed them: 1 row of 201 answered, every one acknowledged as synced.
        //
        // **And never after a sync that failed**, this flush's or an earlier one, the WAL's or the
        // segments'. The first design had the next successful syncfs() cover the failed flush's
        // segments together with its own, and that is not what Linux does: a failed sync reports
        // its error once and marks the pages it could not write clean, so the next one succeeds
        // without writing them, and its checkpoint would vouch for files the device may not have.
        // The segments stay merged and readable; what stops is the claim, and a restart - which
        // replays from the last checkpoint synced before the failure - rebuilds them.
        if (sync_err != 0) {
            freeze_checkpoints(std::string("A flush's segment sync failed (") +
                               std::strerror(sync_err) + ")");
        }
        // What this node holds, so a restart does not have to relearn it - written **before** the
        // checkpoint (#179): a crash between the two left a checkpoint on the disk and no vector for
        // the records before it, which the replay skips and nothing else tells the tracker about.
        // A restart takes the last vector anywhere in the WAL, so the order changes nothing it finds.
        if (background) {
            // The claim now, before the sync starts: what is sealed after that is not what it
            // covers - a later epoch, or rows drained after this position. The vector is written
            // with the checkpoint, when the sync is done.
            update_version_vector_cache();
            if (!checkpoints_frozen()) {
                ask = SealSyncClaim{claim_locked(), seal_epoch_, !unsealed_.empty()};
            }
        } else {
            persist_version_vector_if_changed();
            update_version_vector_cache();   // nothing to do when the persist just did it
        }
        if (!background && !write_failure && !checkpoints_frozen()) {
            // Replay starts at the oldest record a row still waiting in a block needs, and with
            // rows waiting a position cannot say which segments are durable, so the checkpoint names
            // the seal epoch the sync above covered (#165 part 2a) - every epoch before it being
            // covered too, because a sync that failed freezes the checkpoints for good. With nothing
            // waiting it is the eight bytes it always was, which is what makes a clean stop's last
            // checkpoint one an older build can read.
            durable_up_to_ = claim_locked();
            const auto now_ns = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count());
            if (unsealed_.empty()) {
                wal_.append_checkpoint(now_ns, durable_up_to_);
            } else {
                wal_.append_checkpoint(now_ns, durable_up_to_, seal_epoch_);
            }
            // The seals it vouches for (#165 part 2b) - every one so far, by epoch with blocks
            // waiting and by position without - which a merge takes once it is on the device.
            checkpoint_seal_epoch_ = seal_epoch_;
            // `none` makes no promise a sync could keep, so retention need not wait for one. A merge
            // does wait for one, which it makes itself (sync_for_merge()).
            if (fsync_policy_ == FsyncPolicy::NONE) retention_floor_ = durable_up_to_;
        }
    }
    if (ask) ask_seal_sync(*ask);
    // The summaries this seal made due, without mtx_: one reads what the seal just put in the index.
    write_book_summaries(seals);
    const auto merged = SealClock::now();
    const auto ms = [](SealClock::time_point from, SealClock::time_point to) {
        return std::chrono::duration<double, std::milli>(to - from).count();
    };
    OB_LOG_DEBUG("engine", "sealed %zu store(s), %zu row(s): chosen and written in %.2f ms, "
                           "%s %.2f ms, merged and %s in %.2f ms",
                 seals.size(), sealed_rows, ms(started, written),
                 background ? "sync asked in the background," : "synced in", ms(written, synced),
                 background ? "claimed" : "checkpointed", ms(synced, merged));

    if (sync_err != 0) {
        // Counted every time, said loudly once - by the freeze, which is the consequence an
        // operator has to act on (#95's shape).
        registry_.increment_counter("ob_segment_sync_errors_total");
        OB_LOG_DEBUG("engine", "Segment sync failed: %s", std::strerror(sync_err));
    }
    // A write that failed is the flush loop's to count and FLUSH's to answer, as it always was;
    // what changed is that the segments written beside it are in the index first.
    if (write_failure) std::rethrow_exception(write_failure);
    return sync_err;
}

void Engine::note_wal_synced() {
    // Caller holds mtx_, and the WAL has just been synced to its end.
    //
    // **Unless a sync has failed** (#160). A sync that fails after a checkpoint was appended leaves
    // that checkpoint's pages clean and possibly unwritten, and the next sync succeeds without
    // touching them - so taking its success as the checkpoint being durable let retention delete a
    // file whose records a power cut would then need. Measured with the fault injector: the second
    // sync of a WAL file failed, the third succeeded, and the file before it was gone.
    if (checkpoints_frozen()) return;
    retention_floor_ = durable_up_to_;
    // What a merge may take (#165 part 2b) - except under `none`, where nothing was synced and the
    // merges' own sync says it instead.
    if (fsync_policy_ != FsyncPolicy::NONE) durable_seal_epoch_ = checkpoint_seal_epoch_;
}

bool Engine::checkpoints_frozen() {
    // Caller holds mtx_.
    //
    // The WAL writer counts its own failed syncs, whichever path made them - a write under `every`,
    // a rotation, a tick, a FLUSH - so reading its count rather than hooking each path is what
    // keeps a fifth path from being missed. Under `none` there is no promise a failed sync could
    // break, so a failed rotation sync there freezes nothing.
    if (!checkpoints_frozen_ && fsync_policy_ != FsyncPolicy::NONE && wal_.fsync_failures() > 0) {
        freeze_checkpoints("A WAL sync failed");
    }
    return checkpoints_frozen_;
}

void Engine::freeze_checkpoints(const std::string& what_failed) {
    // Caller holds mtx_.
    if (checkpoints_frozen_) return;
    checkpoints_frozen_ = true;
    registry_.set_gauge("ob_checkpoints_frozen", 1);
    OB_LOG_ERROR("engine",
                 "%s. Linux reports a failed sync once and marks the pages it could not write clean, "
                 "so no later sync can vouch for them: from here no checkpoint claims anything and "
                 "WAL retention stays at file %u until this node is restarted. The restart replays "
                 "from the last checkpoint synced before the failure and rebuilds every segment "
                 "written since; the rows are written and readable until then, and the WAL keeps "
                 "every record they need",
                 what_failed.c_str(), retention_floor_.file_index);
}

bool Engine::segment_vouched_for(const SegmentMeta& meta, const WALReplayer::LastCheckpoint& last,
                                 uint64_t local_wal_identity) {
    if (meta.wal_identity == 0 || meta.wal_identity != local_wal_identity) return true;
    if (last.seal_epoch) return meta.seal_epoch <= *last.seal_epoch;
    if (meta.wal_file_index == 0 && meta.wal_byte_offset == 0) return true;   // no position
    WalPosition vouched_to{};
    if (last.covered) {
        vouched_to = *last.covered;
    } else if (last.ordinal == 0 && (!last.any_record || last.first_file_index == 0)) {
        vouched_to = WalPosition{0, 0};
    } else {
        return true;
    }
    const WalPosition at{meta.wal_file_index, static_cast<uint32_t>(meta.wal_byte_offset)};
    return !wal_position_before(vouched_to, at);
}

void Engine::remove_unvouched_segments(const WALReplayer::LastCheckpoint& last) {
    // Runs from open(), before the replay filter is built from the index.
    //
    // A segment is trusted when a checkpoint that survived vouches for it: since #160 a checkpoint
    // is appended only after the segments it claims were synced. A newer segment belongs to a
    // flush whose checkpoint never made it - interrupted mid-write, or a sync that failed, or a
    // power cut before the WAL sync that would have kept the checkpoint - and it may be whole or it
    // may be what the cut left of it. Its position cannot be believed either way: a segment's
    // position speaks for the whole drain that produced it, and a flush cut short can leave some of
    // that drain's segments and not others. So it is removed, and replay rebuilds its rows from the
    // WAL, which holds every one of them: its records are at or after the checkpoint's claim, and
    // retention deletes nothing a synced checkpoint does not vouch for.
    //
    // With no checkpoint at all and a log that starts at its first file, every record is here, so a
    // segment the log never vouched for can be rebuilt from it - a first flush interrupted. And a
    // checkpoint written while rows waited in blocks names a seal epoch instead of a position,
    // because a position cannot say it (#165 part 2a): `segment_vouched_for()` holds all of it.
    if (!last.seal_epoch && !last.covered &&
        !(last.ordinal == 0 && (!last.any_record || last.first_file_index == 0))) {
        // An older build's checkpoint, or a log whose first files retention has taken: the log's
        // account of itself does not say which segments it covers. Taken as they always were.
        OB_LOG_INFO("engine", "The last checkpoint says nothing of what it covered: every segment "
                              "is taken as written");
        return;
    }

    std::vector<std::string> dirs;
    for (const auto& meta : combined_store_.index()) {
        if (!segment_vouched_for(meta, last, wal_identity_)) dirs.push_back(meta.dir_path);
    }
    if (dirs.empty()) {
        OB_LOG_DEBUG("engine", "Every segment of this WAL is vouched for by the last checkpoint");
        return;
    }
    const size_t removed = combined_store_.remove_segments(dirs);
    registry_.increment_counter("ob_segments_rebuilt_from_wal_total", removed);
    OB_LOG_WARN("engine",
                "%zu segment(s) written after the last checkpoint that survived were removed, and "
                "replay rebuilds their rows from the WAL (%zu could not be removed): a flush cut short "
                "by a crash leaves segments no checkpoint vouches for, whole or not",
                removed, dirs.size() - removed);
}

int Engine::sync_segments() {
    // Caller holds flush_mtx_ and not mtx_.
    //
    // Counted when it ran, so a merge knows a sync has come since it wrote (#165 part 2b); under
    // `none` nothing runs here, and a merge syncs for itself.
    if (fsync_policy_ == FsyncPolicy::NONE) return 0;   // that policy promises nothing after a cut
    if (data_dir_fd_ < 0) return EBADF;                 // open() has not run: nothing to vouch for
    const auto started = std::chrono::steady_clock::now();
    const uint64_t stamp = syncs_started_.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (::syncfs(data_dir_fd_) != 0) {
        return errno;
    }
    segment_syncs_ = std::max(segment_syncs_, stamp);
    OB_LOG_DEBUG("engine", "Segments synced in %.2f ms",
                 std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() -
                                                           started).count());
    return 0;
}

void Engine::ask_seal_sync(const SealSyncClaim& claim) {
    // Caller holds flush_mtx_. The claim of one not started yet is replaced: this one's is at or past
    // it, epoch and position both, and the sync that starts next covers what either was for.
    bool replaced = false;
    {
        std::lock_guard<std::mutex> lock(seal_sync_mtx_);
        replaced = seal_sync_asked_.has_value();
        seal_sync_asked_ = claim;
    }
    seal_sync_cv_.notify_all();
    OB_LOG_DEBUG("engine", "Seal sync asked in the background: claim file %u offset %u, epoch %llu%s",
                 claim.position.file_index, claim.position.offset,
                 static_cast<unsigned long long>(claim.seal_epoch),
                 replaced ? " (in place of one not started)" : "");
}

void Engine::seal_sync_loop() {
    std::unique_lock<std::mutex> lock(seal_sync_mtx_);
    seal_sync_alive_ = true;
    for (;;) {
        seal_sync_cv_.wait(lock, [this] { return seal_sync_stop_ || seal_sync_asked_.has_value(); });
        if (!seal_sync_asked_) break;   // stopping, with nothing asked for
        const SealSyncClaim claim = *seal_sync_asked_;
        seal_sync_asked_.reset();
        seal_sync_running_ = true;
        // Numbered before it starts: what a merge wrote after this was not written before it.
        const uint64_t stamp = syncs_started_.fetch_add(1, std::memory_order_acq_rel) + 1;
        // A test's hold (hold_seal_syncs_from_for_test()); UINT64_MAX, and passed at once, otherwise.
        seal_sync_cv_.wait(lock, [&] { return stamp < seal_sync_hold_from_ || seal_sync_stop_; });
        lock.unlock();

        // One sync an iteration, guarded: a sync that throws is a sync that failed, and the loop goes
        // on - ended, no checkpoint would be appended again, retention would stop, and a FLUSH would
        // wait for it for good.
        int err = 0;
        double took = 0;
        try {
            const auto started = std::chrono::steady_clock::now();
            if (data_dir_fd_ < 0) {
                err = EBADF;
            } else if (::syncfs(data_dir_fd_) != 0) {
                err = errno;
            }
            took = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() -
                                                             started).count();
            OB_LOG_DEBUG("engine", "Seal sync %llu in the background: %s in %.2f ms",
                         static_cast<unsigned long long>(stamp), err ? std::strerror(err) : "done",
                         took);
        } catch (const std::exception& e) {
            if (err == 0) err = EIO;
            OB_LOG_ERROR("engine", "Seal sync in the background threw, taken for a failed sync: %s",
                         e.what());
        }

        lock.lock();
        seal_sync_running_ = false;
        seal_sync_ms_ = took;
        ++seal_syncs_finished_;
        if (err != 0) {
            // Kept until taken in, whatever succeeds after it: a failed sync marks the pages it
            // could not write clean, so no later one vouches for them (#160).
            if (seal_sync_errno_ == 0) seal_sync_errno_ = err;
        } else {
            seal_sync_done_ = claim;
            seal_sync_done_stamp_ = stamp;
        }
        seal_sync_cv_.notify_all();   // a receive waiting for it
    }
    seal_sync_alive_ = false;
    seal_sync_cv_.notify_all();
}

void Engine::receive_seal_sync(bool wait) {
    // Caller holds flush_mtx_ and not mtx_.
    std::optional<SealSyncClaim> done;
    int err = 0;
    uint64_t stamp = 0;
    double took = 0;
    {
        std::unique_lock<std::mutex> lock(seal_sync_mtx_);
        if (wait) {
            // Or the thread is gone - stopped, or never started under `none` - and nothing runs.
            seal_sync_cv_.wait(lock, [this] {
                return (!seal_sync_running_ && !seal_sync_asked_) || !seal_sync_alive_;
            });
        }
        done = std::move(seal_sync_done_);
        seal_sync_done_.reset();
        err = seal_sync_errno_;
        seal_sync_errno_ = 0;
        stamp = seal_sync_done_stamp_;
        took = seal_sync_ms_;
    }
    if (!done && err == 0) return;
    segment_syncs_ = std::max(segment_syncs_, stamp);

    TimedLock timed(mtx_, "flush tick: the checkpoint a background sync was for");
    if (err != 0) {
        registry_.increment_counter("ob_segment_sync_errors_total");
        // Worded as the tick's own sync says it: the same failure, and an operator's alert on that
        // line should not depend on which thread ran the sync.
        freeze_checkpoints(std::string("A flush's segment sync failed (") + std::strerror(err) + ")");
        return;
    }
    // What this node holds before the checkpoint, as the synchronous path writes it (#179).
    persist_version_vector_if_changed();
    update_version_vector_cache();
    if (checkpoints_frozen()) return;
    durable_up_to_ = done->position;
    const auto now_ns = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                                  std::chrono::system_clock::now().time_since_epoch())
                                                  .count());
    if (done->blocks_waiting) {
        wal_.append_checkpoint(now_ns, durable_up_to_, done->seal_epoch);
    } else {
        wal_.append_checkpoint(now_ns, durable_up_to_);
    }
    checkpoint_seal_epoch_ = done->seal_epoch;
    OB_LOG_DEBUG("engine", "Checkpoint of a background seal sync (%.2f ms): file %u offset %u, "
                           "epoch %llu", took, durable_up_to_.file_index, durable_up_to_.offset,
                 static_cast<unsigned long long>(done->seal_epoch));
}

void Engine::stop_seal_sync() {
    {
        std::lock_guard<std::mutex> lock(seal_sync_mtx_);
        seal_sync_stop_ = true;
    }
    seal_sync_cv_.notify_all();
    if (seal_sync_thread_.joinable()) seal_sync_thread_.join();
}

void Engine::ask_wal_removal(uint32_t before_index) {
    // Caller holds no engine lock: the flush tick asks after it has decided, under mtx_, what may go.
    bool here = false;
    {
        std::lock_guard<std::mutex> lock(wal_removal_mtx_);
        if (before_index <= wal_removal_asked_) return;   // asked for already, or done
        wal_removal_asked_ = before_index;
        here = !wal_removal_alive_;
    }
    if (!here) {
        wal_removal_cv_.notify_all();
        OB_LOG_DEBUG("engine", "The WAL files below %u are asked to be removed off the flush thread",
                     before_index);
        return;
    }
    // No thread to hand them to - before open(), after close() - so removed here, as before #277.
    std::lock_guard<std::mutex> removing(wal_removing_mtx_);
    const size_t removed = wal_.truncate_before(before_index);
    {
        std::lock_guard<std::mutex> lock(wal_removal_mtx_);
        wal_removal_done_ = std::max(wal_removal_done_, before_index);
    }
    wal_removal_cv_.notify_all();
    OB_LOG_DEBUG("engine", "The WAL files below %u removed on the asking thread, the removal thread not "
                           "running: %zu file(s)",
                 before_index, removed);
}

void Engine::wal_removal_loop() {
    std::unique_lock<std::mutex> lock(wal_removal_mtx_);
    wal_removal_alive_ = true;
    OB_LOG_DEBUG("engine", "WAL removal thread started");
    for (;;) {
        wal_removal_cv_.wait(lock, [this] {
            return wal_removal_stop_ || wal_removal_asked_ > wal_removal_done_;
        });
        // Asked for before it was stopped, done before it stops: close() leaves the directory as a
        // tick that removed its files itself did.
        if (wal_removal_asked_ <= wal_removal_done_) break;
        const uint32_t before = wal_removal_asked_;
        wal_removal_running_ = true;
        lock.unlock();

        // Guarded as the seal sync is: a removal that throws - a file the process may not unlink - is
        // said and the loop goes on, and the next index a tick asks for removes it with the rest, since
        // every file below an index goes. Ended, no file would be removed again for the life of the node.
        size_t removed = 0;
        double took = 0;
        try {
            std::lock_guard<std::mutex> removing(wal_removing_mtx_);
            const auto began = std::chrono::steady_clock::now();
            removed = wal_.truncate_before(before);
            took = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - began)
                       .count();
        } catch (const std::exception& e) {
            OB_LOG_WARN("engine", "Removing the WAL files below %u failed (%s); the next file retention "
                                  "lets go removes them with it",
                        before, e.what());
        }
        if (removed > 0) {
            OB_LOG_DEBUG("engine", "WAL files below %u removed off the flush thread: %zu file(s) in %.1f ms",
                         before, removed, took);
        }

        lock.lock();
        wal_removal_running_ = false;
        wal_removal_done_ = std::max(wal_removal_done_, before);
        wal_removal_cv_.notify_all();   // await_wal_removals_for_test(), stop_wal_removal()
    }
    wal_removal_alive_ = false;
    wal_removal_cv_.notify_all();
    OB_LOG_DEBUG("engine", "WAL removal thread stopped, files below %u removed", wal_removal_done_);
}

void Engine::stop_wal_removal() {
    {
        std::lock_guard<std::mutex> lock(wal_removal_mtx_);
        wal_removal_stop_ = true;
    }
    wal_removal_cv_.notify_all();
    if (wal_removal_thread_.joinable()) wal_removal_thread_.join();
}

void Engine::await_wal_removals_for_test() {
    std::unique_lock<std::mutex> lock(wal_removal_mtx_);
    wal_removal_cv_.wait(lock, [this] {
        return (!wal_removal_running_ && wal_removal_asked_ <= wal_removal_done_) || !wal_removal_alive_;
    });
}

void Engine::apply_delta_replayed(const DeltaUpdate& delta, const Level* levels, bool own) {
    // Caller holds mtx_, and has seeded the record's number under the origin that wrote it
    // (#179) - replay_wal_tail() does, for the records it skips as stored too - and says whether
    // that origin is this node's, which the rows carry to their segment (#184).
    //
    // No number is assigned here: this record was written once already and carries its
    // number. seed() restores the counters from it without reporting a gap — the gap, if
    // there was one, was recorded when the records were first written, and re-reporting it
    // would append a second GAP for the same hole on every restart.
    const std::string symbol_key = std::string(delta.symbol) + "." + delta.exchange;

    LiveBook& book = get_or_create_book(symbol_key, delta.symbol, delta.exchange);
    bool gap_detected = false;
    (void)ob::apply_delta(*book.buffer, delta, levels, gap_detected);

    const RowName& name = row_names_.of(delta.symbol, delta.exchange, book.name);
    for (uint16_t i = 0; i < delta.n_levels; ++i) {
        queue_row(name, delta, i, levels[i], own);
    }
}

uint64_t Engine::replay_wal_tail(WALReplayer& replayer, const WALReplayer::LastCheckpoint& last) {
    // `last` is the first pass, taken in open() before the segments it does not vouch for were
    // removed (#160); the filter below is built from the segments that remain.

    // What each symbol already has on disk, so a record a segment covers is not applied twice.
    // This closes the window between writing segments and appending the checkpoint: a crash in
    // there replays records that are already durable, and duplicated rows are as wrong as lost
    // ones.
    //
    // Two answers, and the first one is a fact. Every segment records the WAL position its rows
    // came from, so "this record is already stored" is a position comparison — and a per-symbol
    // one, which is sound even when a crash left one symbol's segment written and another's not.
    // The timestamp comparison is the fallback for segments written before positions were
    // recorded; it is exact only while timestamps for a symbol increase, which a single node
    // guarantees and multi-master does not, because a peer's record carries the origin's clock
    // (#63).
    //
    // The fallback compares with the time of each segment's **last** row, not its newest. The two
    // were one field until #166 made a segment record its rows' range, and the fallback keeps the
    // number it always read: were it to read the newest instead, its error with times that do not
    // rise would turn from a record applied twice into a record never applied.
    struct DurableUpTo {
        uint32_t wal_file_index{0};
        uint64_t wal_byte_offset{0};
        bool     has_position{false};
        uint64_t last_row_ts_ns{0};
    };
    std::unordered_map<std::string, DurableUpTo> durable;
    for (const auto& meta : combined_store_.index()) {
        const std::string key = meta.symbol + "." + meta.exchange;
        auto& d = durable[key];
        if (meta.last_row_ts_ns > d.last_row_ts_ns) d.last_row_ts_ns = meta.last_row_ts_ns;
        // Trust a position only if it was written against this WAL. A snapshot or a shard
        // migration ships whole segment directories, so a received segment carries the sender's
        // position — believing it would skip records this node never stored. A zero position means
        // the segment predates this record-keeping, not offset zero.
        const bool has_pos = meta.wal_identity != 0 && meta.wal_identity == wal_identity_ &&
                             (meta.wal_file_index != 0 || meta.wal_byte_offset != 0);
        if (has_pos) {
            const bool later = !d.has_position ||
                               meta.wal_file_index > d.wal_file_index ||
                               (meta.wal_file_index == d.wal_file_index &&
                                meta.wal_byte_offset > d.wal_byte_offset);
            if (later) {
                d.wal_file_index  = meta.wal_file_index;
                d.wal_byte_offset = meta.wal_byte_offset;
                d.has_position    = true;
            }
        }
    }

    uint64_t applied = 0;
    uint64_t skipped = 0;
    uint64_t skipped_by_timestamp = 0;
    uint64_t records = 0;
    uint64_t seeded_other_origins = 0;

    bool invalid_exchange = false;
    replayer.replay_after(last, [&](const WALReplayContext& ctx) {
        if (invalid_exchange) return;
        ++records;
        if (ctx.header.record_type != WAL_RECORD_DELTA) return;
        if (ctx.payload_len < sizeof(DeltaUpdate)) {
            OB_LOG_WARN("engine", "WAL replay: DELTA payload too short (%zu < %zu), skipping",
                        ctx.payload_len, sizeof(DeltaUpdate));
            return;
        }

        DeltaUpdate delta{};
        std::memcpy(&delta, ctx.payload, sizeof(DeltaUpdate));

        const size_t levels_bytes = static_cast<size_t>(delta.n_levels) * sizeof(Level);
        if (sizeof(DeltaUpdate) + levels_bytes > ctx.payload_len) {
            OB_LOG_WARN("engine",
                        "WAL replay: payload holds %zu bytes but %u levels need %zu, skipping",
                        ctx.payload_len, delta.n_levels, sizeof(DeltaUpdate) + levels_bytes);
            return;
        }

        if (dotted_exchange({delta.exchange, strnlen(delta.exchange, sizeof(delta.exchange))})) {
            invalid_exchange = true;
            return;
        }

        const std::string key = std::string(delta.symbol) + "." + delta.exchange;

        // Every DELTA of the tail is a record this node holds - stored already, or applied below -
        // so its number is seen, and seen **from the origin its header names** (#179). Seeding this
        // node's own origin for all of them made a record a peer sent into one this node wrote: after
        // a restart that peer, asked what it holds, sent it again, and the receive path found its
        // number unseen for that origin and applied it into append-only storage a second time -
        // 200 rows where the writer held 100. A legacy record carries no origin and is this node's.
        // Seeded here rather than in apply_delta_replayed(), so the records a segment already holds
        // are seen too: they were skipped without a trace before.
        std::unique_lock<std::mutex> lock(mtx_);
        const uint16_t origin = ctx.origin_node_id != 0 ? ctx.origin_node_id : mm_config_.node_id;
        seq_tracker_.seed(key, origin, delta.sequence_number);
        if (origin != mm_config_.node_id) ++seeded_other_origins;

        auto it = durable.find(key);
        if (it != durable.end()) {
            const auto& d = it->second;
            if (d.has_position) {
                const bool already_stored =
                    ctx.wal_file_index < d.wal_file_index ||
                    (ctx.wal_file_index == d.wal_file_index &&
                     ctx.wal_byte_offset < d.wal_byte_offset);
                if (already_stored) {
                    ++skipped;
                    return;
                }
            } else if (delta.timestamp_ns <= d.last_row_ts_ns) {
                // Legacy segment with no recorded position. Same behaviour as before, and the same
                // assumption: it holds on a single node and can misfire in multi-master.
                ++skipped_by_timestamp;
                return;
            }
        }

        // Copied, not cast: see level_payload.hpp and #127. A local scratch buffer here rather
        // than a member, because this runs once per record at startup and never again.
        std::vector<Level> level_scratch;
        const Level* levels = levels_from_payload(ctx.payload, delta.n_levels, level_scratch);

        apply_delta_replayed(delta, levels, origin == mm_config_.node_id);
        ++applied;
    });

    if (invalid_exchange) {
        // The reader has closed its files. The engine is not serving yet. Its destructor calls
        // close(), which must neither seal this prefix nor publish a vector describing it.
        pending_rows_.clear();
        vector_changes_bytes_ = 0;
        refuse_stored_exchange("WAL tail");
    }

    // skipped should be zero on a clean checkpoint; anything else means the crash
    // landed between writing segments and recording that fact.
    OB_LOG_INFO("engine",
                "WAL replay: records=%llu applied=%llu skipped_by_position=%llu "
                "skipped_by_timestamp=%llu other_origins=%llu",
                static_cast<unsigned long long>(records),
                static_cast<unsigned long long>(applied),
                static_cast<unsigned long long>(skipped),
                static_cast<unsigned long long>(skipped_by_timestamp),
                static_cast<unsigned long long>(seeded_other_origins));
    // The first pass's count: this one begins where the checkpoint does not cover, and reads only
    // the files from there (#174).
    if (last.tears_skipped > 0) {
        // Only reachable for a WAL an **older build** left behind: since #126 a writer that tears a
        // record abandons the file, and such a file ends mid-record, which every reader here has
        // always tolerated without a checksum ever being compared. So this line means "this
        // directory was written by a build that kept appending behind a torn record, and the
        // records behind it have been recovered" - which is worth saying once, because on the
        // previous build they were silently lost.
        OB_LOG_WARN("engine",
                    "%zu WAL file(s) ended in a torn record and were stepped over: their "
                    "successors were replayed. A file in this state was written by a build from "
                    "before the writer abandoned a file it tore, and on that build the records "
                    "behind the tear did not survive a restart",
                    last.tears_skipped);
    }
    if (skipped_by_timestamp > 0) {
        OB_LOG_WARN("engine",
                    "%llu records were skipped by timestamp because their symbol's segments carry "
                    "no WAL position — pre-#63 data, where an out-of-order timestamp can hide a "
                    "record that was never stored",
                    static_cast<unsigned long long>(skipped_by_timestamp));
    }

    registry_.set_gauge("ob_pending_rows", static_cast<int64_t>(queued_rows()));
    return applied;
}

void Engine::flush_incremental() {
    flush_everything(/*claim_regardless=*/false);
}

void Engine::flush_everything(bool claim_regardless) {
    // One flush at a time, whichever thread asks. A client FLUSH arriving while
    // flush_loop() was mid-tick used to produce two Phase B passes over the same
    // active segment, and the segment ended up in the query index twice.
    std::lock_guard<std::mutex> flush_lock(flush_mtx_);
    // A tick's background sync first, and its checkpoint (#190): this flush's own comes after it, so
    // the last one in the log is this one - which a FLUSH is asked for, and a drop depends on.
    receive_seal_sync(/*wait=*/true);

    // Phase A: the rows waiting and the WAL's sync, with the engine's lock only to take them, as the
    // tick takes its own (#190). It synced under the lock until then, and every writer waited for the
    // fsync. A client asked for this one, so a client is told: `FLUSH` answering `OK` over a failed
    // sync is the same lie as `INSERT` doing it.
    {
        WalPosition covered{};
        PendingQueue::Batch batch =
            take_pending_synced("FLUSH", "Engine: WAL sync failed during FLUSH", covered);
        drain_batch(batch, covered, /*mtx_held=*/false);
    }
    // Phase B: segment I/O + merge, outside mtx_ so writers are not blocked. A client asked for
    // this flush, so a client is told when its segments could not be made durable (#160) - the
    // same rule as a failed WAL sync above.
    if (const int err = flush_write_and_merge(/*seal_all=*/true, kNoRowLimit, claim_regardless);
        err != 0) {
        throw std::runtime_error(std::string("Engine: segment sync failed during FLUSH: ") +
                                 std::strerror(err));
    }
}

} // namespace ob
