#include "orderbook/columnar_store.hpp"
#include "orderbook/scan_pool.hpp"
#include "orderbook/durable_file.hpp"
#include "orderbook/codec.hpp"
#include "orderbook/column_codec.hpp"
#include "orderbook/crc32c.hpp"
#include "orderbook/price_side.hpp"
#include "orderbook/logger.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cerrno>
#include <chrono>
#include <compare>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>

namespace ob {

namespace fs = std::filesystem;

// ── Constructor ───────────────────────────────────────────────────────────────

namespace {

// The per-symbol writers, combined reader and temporary writers for a directory
// share one order. Open an existing store before writing to it: indexing its
// segments restores the high-water mark. No global lock is taken during a seal.
std::shared_ptr<std::atomic<uint64_t>> directory_order(const std::string& base) {
    using Counter = std::atomic<uint64_t>;
    static std::mutex mutex;
    static std::map<std::string, std::weak_ptr<Counter>> active;
    // Resolve alternate spellings of a root when a store is attached. No
    // filesystem lookup happens on the row, seal or query paths.
    std::error_code ec;
    const auto absolute = fs::absolute(base, ec);
    const auto path = ec ? fs::path{} : fs::weakly_canonical(absolute, ec);
    const std::string key = ec || path.empty() ? base : path.string();
    std::lock_guard lock(mutex);
    if (const auto it = active.find(key); it != active.end()) {
        if (auto existing = it->second.lock()) return existing;
    }
    std::erase_if(active, [](const auto& entry) { return entry.second.expired(); });
    auto counter = std::make_shared<Counter>(0);
    active[key] = counter;
    OB_LOG_DEBUG("columnar", "new segment write order for %s", base.c_str());
    return counter;
}

} // anonymous namespace

ColumnarStore::ColumnarStore(std::string_view base_dir, uint64_t segment_duration_ns,
                             OwnIndex own_index)
    : base_dir_(base_dir)
    , segment_duration_ns_(segment_duration_ns)
    , own_index_(own_index)
    , write_order_(directory_order(base_dir_))
{}

// ── Reader generations (#165 part 2b) ─────────────────────────────────────────

namespace detail {

namespace {
// While a release on this thread lets go of a chain: the one link it still has to let go of. A
// link's release hands over at most its own successor, and the slot is empty whenever a link is
// let go of, so one slot is the whole queue. It is the `next` of the generation whose destructor
// drains the chain - memory that lives until that destructor returns, and nothing to allocate.
thread_local std::shared_ptr<ReaderGeneration>* releasing = nullptr;
}  // namespace

ReaderGeneration::~ReaderGeneration() {
    if (!next) return;
    if (releasing != nullptr) {
        *releasing = std::move(next);
        return;
    }
    releasing = &next;
    while (next) {
        std::shared_ptr<ReaderGeneration> link = std::move(next);
        // The last reference, or not: if it is, its destructor hands its successor to the slot.
        link.reset();
    }
    releasing = nullptr;
}

}  // namespace detail

// ── A merge's inputs, as its segment names them (#165 part 2b) ───────────────

SegmentInput SegmentInput::of(const SegmentMeta& meta) {
    SegmentInput in;
    in.dir_name        = fs::path(meta.dir_path).filename().string();
    in.wal_identity    = meta.wal_identity;
    in.wal_file_index  = meta.wal_file_index;
    in.wal_byte_offset = meta.wal_byte_offset;
    in.seal_epoch      = meta.seal_epoch;
    in.write_order     = meta.write_order;
    in.row_count       = meta.row_count;
    in.start_ts_ns     = meta.start_ts_ns;
    in.end_ts_ns       = meta.end_ts_ns;
    return in;
}

bool SegmentInput::names(const SegmentMeta& meta) const {
    // A previous writer can compact ranked inputs. Its lineage has no
    // order field. Require every identity field that writer could record.
    return fs::path(meta.dir_path).filename().string() == dir_name &&
           meta.wal_identity == wal_identity && meta.wal_file_index == wal_file_index &&
           meta.wal_byte_offset == wal_byte_offset && meta.seal_epoch == seal_epoch &&
           (write_order == 0 || meta.write_order == write_order) && meta.row_count == row_count &&
           meta.start_ts_ns == start_ts_ns && meta.end_ts_ns == end_ts_ns;
}

// ── Blocks: drained rows before a seal (#165 part 2a) ────────────────────────

std::shared_ptr<const RowBlock> RowBlock::make(std::string symbol, std::string exchange,
                                               std::vector<SnapshotRow> rows) {
    if (rows.empty()) return nullptr;
    uint64_t min_ts = rows.front().timestamp_ns;
    uint64_t max_ts = rows.front().timestamp_ns;
    uint64_t max_seq = 0;
    for (const auto& r : rows) {
        min_ts = std::min(min_ts, r.timestamp_ns);
        max_ts = std::max(max_ts, r.timestamp_ns);
        max_seq = std::max(max_seq, r.sequence_number);
    }
    // Rows whose owner nobody states count as own, as a row appended alone does: a counter
    // continued from too low a number would hand a number out twice, and a peer drops the second
    // record as the first.
    return make(std::move(symbol), std::move(exchange), std::move(rows), min_ts, max_ts, nullptr,
                max_seq, /*all_own=*/true);
}

std::shared_ptr<const RowBlock> RowBlock::make(std::string symbol, std::string exchange,
                                               std::vector<SnapshotRow> rows,
                                               uint64_t min_ts_ns, uint64_t max_ts_ns,
                                               std::shared_ptr<RowBufferPool> pool,
                                               uint64_t max_own_seq, bool all_own) {
    if (rows.empty()) {
        if (pool) pool->give_back(std::move(rows));
        return nullptr;
    }
    auto block = std::make_unique<RowBlock>();
    block->symbol      = std::move(symbol);
    block->exchange    = std::move(exchange);
    block->min_ts_ns   = min_ts_ns;
    block->max_ts_ns   = max_ts_ns;
    block->max_own_seq = max_own_seq;
    block->all_own     = all_own;
    block->rows      = std::move(rows);
    if (!pool) return std::shared_ptr<const RowBlock>(std::move(block));
    // The deleter runs wherever the last reference goes - a seal, a snapshot install, or a query
    // that copied the blocks before the seal took them out of the index.
    return std::shared_ptr<const RowBlock>(block.release(), [pool = std::move(pool)](const RowBlock* b) {
        std::unique_ptr<RowBlock> gone(const_cast<RowBlock*>(b));
        pool->give_back(std::move(gone->rows));
    });
}

std::vector<SnapshotRow> RowBufferPool::take(size_t rows) {
    std::vector<SnapshotRow> out;
    if (rows == 0) return out;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        size_t best = spare_.size();
        for (size_t i = 0; i < spare_.size(); ++i) {
            const size_t cap = spare_[i].capacity();
            if (cap < rows || cap > 2 * rows + 4096) continue;
            if (best == spare_.size() || cap < spare_[best].capacity()) best = i;
        }
        if (best != spare_.size()) {
            std::swap(spare_[best], spare_.back());
            out = std::move(spare_.back());
            spare_.pop_back();
            spare_rows_ -= std::min(spare_rows_, out.capacity());
            return out;
        }
    }
    out.reserve(rows);
    return out;
}

void RowBufferPool::give_back(std::vector<SnapshotRow>&& rows) noexcept {
    rows.clear();
    const size_t cap = rows.capacity();
    if (cap == 0) return;
    try {
        std::lock_guard<std::mutex> lock(mtx_);
        if (spare_rows_ + cap > max_spare_rows_) return;
        spare_.push_back(std::move(rows));
        spare_rows_ += cap;
    } catch (...) {
        // A spare that cannot be kept is freed with `rows`; only the reuse is lost.
    }
}

size_t RowBufferPool::spare_rows() const {
    std::lock_guard<std::mutex> lock(mtx_);
    return spare_rows_;
}

void ColumnarStore::publish_blocks(const std::vector<std::shared_ptr<const RowBlock>>& blocks) {
    if (blocks.empty()) return;
    size_t rows = 0;
    std::vector<std::string> falsified;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        for (const auto& b : blocks) {
            if (!b) continue;
            SymbolIndex& si = by_symbol_[index_key(b->symbol, b->exchange)];
            si.blocks.push_back(b);
            rows += b->rows.size();
            // A row at or before a summary's time, arriving after it - an event time a client gave
            // (#105), a peer's backlog - is a row it does not hold: out of the index before anyone
            // can read the row (#233).
            falsify_summaries_locked(si, b->min_ts_ns, falsified);
        }
        unsealed_rows_ += rows;
    }
    if (!falsified.empty()) {
        report_falsified(falsified, "a row at or before the time each is as of was published after it");
    }
    OB_LOG_DEBUG("columnar", "published %zu block(s) of %zu row(s) for queries to read unsealed",
                 blocks.size(), rows);
}

void ColumnarStore::drop_blocks() {
    size_t blocks = 0;
    size_t rows = 0;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        for (auto it = by_symbol_.begin(); it != by_symbol_.end();) {
            blocks += it->second.blocks.size();
            it->second.blocks.clear();
            it = it->second.tiers.empty() ? by_symbol_.erase(it) : std::next(it);
        }
        rows = unsealed_rows_;
        unsealed_rows_ = 0;
    }
    OB_LOG_DEBUG("columnar", "dropped %zu unsealed block(s) of %zu row(s)", blocks, rows);
}

void ColumnarStore::abandon_active() {
    std::vector<SegmentMeta> rolled;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        rolled.swap(rolled_segments_);
    }
    for (const auto& meta : rolled) {
        std::error_code ec;
        fs::remove_all(meta.dir_path, ec);
        OB_LOG_WARN("columnar", "removed %s, which a rollover wrote for a seal that then failed; its "
                                "rows are written again by the next one%s",
                    meta.dir_path.c_str(), ec ? " (and it could not be removed)" : "");
    }
    has_active_segment_ = false;
    active_row_count_   = 0;
    active_has_raw_qty_ = false;
    active_own_max_     = 0;
    price_buf_.clear();
    qty_buf_.clear();
    ts_buf_.clear();
    cnt_buf_.clear();
    side_buf_.clear();
    level_buf_.clear();
    seq_buf_.clear();
}

size_t ColumnarStore::seal_blocks(const std::string& symbol, const std::string& exchange,
                                  size_t count, const std::vector<SegmentMeta>& segments) {
    size_t refused = 0;
    size_t rows = 0;
    size_t taken = 0;
    std::vector<std::string> falsified;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        auto& entry = by_symbol_[index_key(symbol, exchange)];
        for (; taken < count && !entry.blocks.empty(); ++taken) {
            rows += entry.blocks.front()->rows.size();
            entry.blocks.pop_front();
        }
        unsealed_rows_ -= std::min(rows, unsealed_rows_);
        for (const auto& meta : segments) {
            if (!insert_locked(meta)) {
                ++refused;
                continue;
            }
            // Keep the conservative invalidation from #278, including
            // stores with earlier segments that have no write order.
            SymbolIndex& si = by_symbol_[index_key(meta.symbol, meta.exchange)];
            if (overlaps_later_range_locked(si, meta)) falsify_summaries_locked(si, meta.start_ts_ns, falsified);
        }
        if (entry.tiers.empty() && entry.blocks.empty()) by_symbol_.erase(index_key(symbol, exchange));
    }
    if (!falsified.empty()) {
        report_falsified(falsified, "a late seal overlapped an existing segment");
    }
    if (taken != count) {
        OB_LOG_ERROR("columnar", "sealing %s.%s: asked to replace %zu block(s) and found %zu - the "
                                 "blocks a seal wrote from are not the ones published first",
                     symbol.c_str(), exchange.c_str(), count, taken);
    }
    if (refused > 0) {
        OB_LOG_ERROR("columnar", "sealing %s.%s: %zu segment(s) already in the index were refused",
                     symbol.c_str(), exchange.c_str(), refused);
    }
    OB_LOG_DEBUG("columnar", "sealed %s.%s: %zu block(s), %zu row(s), into %zu segment(s)",
                 symbol.c_str(), exchange.c_str(), taken, rows, segments.size());
    return refused;
}

// ── The index, per symbol (#165) ──────────────────────────────────────────────

std::string ColumnarStore::index_key(std::string_view symbol, std::string_view exchange) {
    std::string key;
    key.reserve(symbol.size() + 1 + exchange.size());
    key.append(symbol);
    key.push_back('\0');
    key.append(exchange);
    return key;
}

bool ColumnarStore::still_indexed(const std::string& dir) const {
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    return indexed_dirs_.count(dir) != 0;
}

bool ColumnarStore::holds(std::string_view symbol, std::string_view exchange) const {
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return false;
    const auto& tiers = it->second.tiers;
    return !it->second.blocks.empty() ||
           std::any_of(tiers.begin(), tiers.end(),
                       [](const WidthTier& t) { return !t.segments.empty(); });
}

// ── Private helpers ───────────────────────────────────────────────────────────

std::string ColumnarStore::segment_dir(const std::string& symbol,
                                        const std::string& exchange,
                                        uint64_t start_ts,
                                        uint64_t end_ts) const {
    std::ostringstream oss;
    oss << base_dir_ << "/" << symbol << "/" << exchange << "/"
        << start_ts << "_" << end_ts;
    return oss.str();
}

void ColumnarStore::ensure_dirs(const std::string& path) const {
    fs::create_directories(path);
}

/// How many segments may share one event-time span before this gives up. A backfill re-run
/// produces one collision, not thousands; a number this large being reached means something is
/// rewriting the same span in a loop, and failing the flush is the honest answer to that.
static constexpr uint32_t kMaxSegmentsPerSpan = 10000;

std::string ColumnarStore::create_unique_segment_dir(const std::string& symbol,
                                                     const std::string& exchange,
                                                     uint64_t start_ts,
                                                     uint64_t end_ts) const {
    const std::string base = segment_dir(symbol, exchange, start_ts, end_ts);
    ensure_dirs(fs::path(base).parent_path().string());

    std::error_code ec;
    if (fs::create_directory(base, ec)) return base;
    if (ec) {
        throw std::runtime_error("ColumnarStore: cannot create segment directory '" + base +
                                 "': " + ec.message());
    }

    // The span is taken. Before #136 this is where the second flush wrote over the first.
    for (uint32_t n = 1; n < kMaxSegmentsPerSpan; ++n) {
        const std::string candidate = base + "_" + std::to_string(n);
        if (fs::create_directory(candidate, ec)) {
            OB_LOG_INFO("columnar",
                        "Segment span %llu_%llu for %s.%s is already stored; this flush writes "
                        "'%s' instead of overwriting it",
                        static_cast<unsigned long long>(start_ts),
                        static_cast<unsigned long long>(end_ts),
                        symbol.c_str(), exchange.c_str(), candidate.c_str());
            return candidate;
        }
        if (ec) {
            throw std::runtime_error("ColumnarStore: cannot create segment directory '" +
                                     candidate + "': " + ec.message());
        }
    }
    throw std::runtime_error("ColumnarStore: " + std::to_string(kMaxSegmentsPerSpan) +
                             " segments already share the span " + std::to_string(start_ts) +
                             "_" + std::to_string(end_ts) + " for " + symbol + "." + exchange);
}


namespace {

/// Where a corrected meta.json waits for its sync before a rename publishes it (#166).
constexpr const char* kRangeRepairFile = "meta.json.range";

/// Write `bytes` to a new file at `path`, and throw if any of it does not reach the file (#160).
///
/// The column files and meta.json went through `std::ofstream` and nothing read its state, so a
/// full disk produced a short file, the segment was merged as if whole, and a checkpoint claimed
/// its rows. Now a refused write, a short one, or a close that reports a deferred error (NFS does)
/// is an exception, which the flush turns into a failed flush: the rows stay in memory, no
/// checkpoint claims them, and the next flush writes a new segment. A raw write rather than a
/// stream also makes one system call of a column that a stream would cut into buffer-sized pieces.
void write_file_checked(const std::string& path, const void* data, size_t bytes) {
    // OB_DURABLE: a segment file - Engine::sync_segments() takes it to the device with one syncfs()
    // before any checkpoint claims its rows, and startup removes it if none does (#160).
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        throw std::runtime_error("ColumnarStore: cannot create " + path + ": " +
                                 std::strerror(errno));
    }
    const char* p = static_cast<const char*>(data);
    size_t left = bytes;
    while (left > 0) {
        const ssize_t n = ::write(fd, p, left);
        if (n < 0) {
            if (errno == EINTR) continue;
            const int err = errno;
            ::close(fd);
            throw std::runtime_error("ColumnarStore: cannot write " + path + ": " +
                                     std::strerror(err));
        }
        p += n;
        left -= static_cast<size_t>(n);
    }
    if (::close(fd) != 0) {
        throw std::runtime_error("ColumnarStore: cannot close " + path + ": " +
                                 std::strerror(errno));
    }
}

}  // namespace

size_t LevelSet::count(const Bits& bits) {
    size_t n = 0;
    for (const uint64_t w : bits) n += static_cast<size_t>(__builtin_popcountll(w));
    return n;
}

std::shared_ptr<const LevelSet> LevelSet::from_columns(const std::vector<uint8_t>& sides,
                                                       const std::vector<uint16_t>& levels) {
    auto set = std::make_shared<LevelSet>();
    const size_t n = std::min(sides.size(), levels.size());
    for (size_t i = 0; i < n; ++i) {
        const uint16_t level = levels[i];
        if (level >= kLevels) return nullptr;
        Bits* bits = sides[i] == SIDE_BID ? &set->bid : sides[i] == SIDE_ASK ? &set->ask : nullptr;
        if (bits == nullptr) return nullptr;
        (*bits)[level / 64] |= uint64_t{1} << (level % 64);
    }
    return set;
}

std::string LevelSet::to_hex(const Bits& bits, bool trimmed) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out(kLevels / 4, '0');
    for (size_t d = 0; d < kLevels / 4; ++d) {
        const unsigned nibble = static_cast<unsigned>((bits[(4 * d) / 64] >> ((4 * d) % 64)) & 0xF);
        out[kLevels / 4 - 1 - d] = kDigits[nibble];
    }
    if (trimmed) {
        const size_t first = out.find_first_not_of('0');
        out.erase(0, first == std::string::npos ? out.size() - 1 : first);
    }
    return out;
}

bool LevelSet::from_hex(const std::string& hex, Bits& bits) {
    static_assert(kLevels % 4 == 0, "a digit is four levels");
    // Every digit, or - as segment format 3 writes it - without the leading zeros: a shorter string
    // that begins with a zero is neither, which is what a string cut short of a digit mostly is.
    if (hex.empty() || hex.size() > kLevels / 4) return false;
    if (hex.size() < kLevels / 4 && hex.size() > 1 && hex[0] == '0') return false;
    bits.fill(0);
    for (size_t d = 0; d < hex.size(); ++d) {
        const char c = hex[hex.size() - 1 - d];
        uint64_t nibble = 0;
        if (c >= '0' && c <= '9') {
            nibble = static_cast<uint64_t>(c - '0');
        } else if (c >= 'a' && c <= 'f') {
            nibble = static_cast<uint64_t>(c - 'a' + 10);
        } else {
            return false;
        }
        bits[(4 * d) / 64] |= nibble << ((4 * d) % 64);
    }
    return true;
}

void ColumnarStore::write_meta_json(const std::string& dir, const SegmentMeta& meta,
                                    const std::vector<SegmentInput>* inputs) const {
    const std::string content = meta_json(meta, inputs);
    write_file_checked(dir + "/meta.json", content.data(), content.size());
}

std::string ColumnarStore::meta_json(const SegmentMeta& meta,
                                     const std::vector<SegmentInput>* inputs) const {
    std::ostringstream f;
    f << "{\"format_version\":" << meta.format_version
      << ",\"start_ts_ns\":" << meta.start_ts_ns
      << ",\"end_ts_ns\":"   << meta.end_ts_ns
      << ",\"row_count\":"   << meta.row_count
      << ",\"first_price\":" << meta.first_price
      << ",\"has_raw_qty\":"  << (meta.has_raw_qty ? "true" : "false")
      << ",\"max_sequence_number\":" << meta.max_sequence_number
      << ",\"wal_identity\":"        << meta.wal_identity
      << ",\"wal_file_index\":"      << meta.wal_file_index
      << ",\"wal_byte_offset\":"     << meta.wal_byte_offset
      << ",\"seal_epoch\":"          << meta.seal_epoch
      << ",\"write_order\":"         << meta.write_order
      << ",\"symbol\":\""    << meta.symbol   << "\""
      << ",\"exchange\":\""  << meta.exchange << "\""
      << ",\"last_row_ts_ns\":" << meta.last_row_ts_ns;
    // Only ever written as "rows": a meta.json without the key is one written before #166, and
    // that absence is what the repair at open looks for.
    if (meta.time_range_is_rows) f << ",\"time_range\":\"rows\"";
    // A merge's (#165 part 2b), last, and in keys no reader of the ones above searches for: the
    // parser finds a key by its first occurrence, and an older build parses this file too.
    if (meta.merge_level > 0) f << ",\"merge_level\":" << meta.merge_level;
    // #184's, likewise last and in keys no older reader searches for. Absent means unknown - a
    // segment written before them, or a merge of one - and a start then does what it always did.
    if (meta.has_own_max) {
        f << ",\"own_origin\":" << meta.own_origin
          << ",\"own_max_sequence\":" << meta.own_max_sequence;
        if (meta.has_received_rows) f << ",\"received_rows\":true";
    }
    // #47's, in keys no older reader searches for either; absent is unknown, and a reader then
    // reads the segment whatever the book already holds.
    if (meta.levels != nullptr) {
        // Without the leading zeros in format 3: all 250 digits a side were over half of a
        // meta.json, and a segment of a few thousand rows paid a tenth of a byte a row for them. A
        // format-2 segment's meta.json keeps every digit, since a build before format 3 reads it.
        const bool trimmed = meta.format_version >= kColumnarFormatV3;
        f << ",\"bid_levels\":\"" << LevelSet::to_hex(meta.levels->bid, trimmed) << "\""
          << ",\"ask_levels\":\"" << LevelSet::to_hex(meta.levels->ask, trimmed) << "\"";
    }
    // #47 step 2's, likewise: absent is unknown, and a scan with a price condition reads it.
    if (meta.has_price_range) {
        f << ",\"min_price\":" << meta.min_price << ",\"max_price\":" << meta.max_price;
    }
    if (inputs != nullptr && !inputs->empty()) {
        f << ",\"compacted_from\":[";
        for (size_t i = 0; i < inputs->size(); ++i) {
            const SegmentInput& in = (*inputs)[i];
            f << (i == 0 ? "" : ",")
              << "{\"dir\":\"" << in.dir_name << "\""
              << ",\"identity\":" << in.wal_identity
              << ",\"file\":" << in.wal_file_index
              << ",\"offset\":" << in.wal_byte_offset
              << ",\"epoch\":" << in.seal_epoch
              << ",\"order\":" << in.write_order
              << ",\"rows\":" << in.row_count
              << ",\"from\":" << in.start_ts_ns
              << ",\"to\":" << in.end_ts_ns << "}";
        }
        f << "]";
    }
    f << "}";
    return f.str();
}

bool ColumnarStore::parse_meta_json(const std::string& path, SegmentMeta& out,
                                    std::vector<SegmentInput>* inputs) const {
    std::ifstream f(path);
    if (!f.is_open()) return false;

    std::string content((std::istreambuf_iterator<char>(f)),
                         std::istreambuf_iterator<char>());

    // Simple hand-written JSON parser for the fixed schema:
    // {"start_ts_ns":N,"end_ts_ns":N,"row_count":N,"first_price":N,
    //  "has_raw_qty":bool,"symbol":"S","exchange":"E"}
    // Absent and zero are different answers for some keys, so the lookup can say which.
    auto find_uint64 = [&](const std::string& key) -> std::optional<uint64_t> {
        std::string search = "\"" + key + "\":";
        auto pos = content.find(search);
        if (pos == std::string::npos) return std::nullopt;
        pos += search.size();
        // skip whitespace
        while (pos < content.size() && content[pos] == ' ') ++pos;
        uint64_t val = 0;
        while (pos < content.size() && content[pos] >= '0' && content[pos] <= '9') {
            val = val * 10 + static_cast<uint64_t>(content[pos] - '0');
            ++pos;
        }
        return val;
    };
    auto extract_uint64 = [&](const std::string& key) -> uint64_t {
        return find_uint64(key).value_or(0);
    };

    // A signed one, which a price is: nothing when absent or not a number, so that a key cut short
    // reads as unknown rather than as zero (#47 step 2).
    auto find_int64 = [&](const std::string& key) -> std::optional<int64_t> {
        const std::string search = "\"" + key + "\":";
        auto pos = content.find(search);
        if (pos == std::string::npos) return std::nullopt;
        pos += search.size();
        const bool negative = pos < content.size() && content[pos] == '-';
        if (negative) ++pos;
        uint64_t magnitude = 0;
        size_t digits = 0;
        while (pos < content.size() && content[pos] >= '0' && content[pos] <= '9') {
            const uint64_t d = static_cast<uint64_t>(content[pos] - '0');
            if (magnitude > (UINT64_MAX - d) / 10) return std::nullopt;
            magnitude = magnitude * 10 + d;
            ++pos;
            ++digits;
        }
        const uint64_t limit = negative ? static_cast<uint64_t>(INT64_MAX) + 1 : static_cast<uint64_t>(INT64_MAX);
        if (digits == 0 || magnitude > limit) return std::nullopt;
        return negative ? static_cast<int64_t>(0 - magnitude) : static_cast<int64_t>(magnitude);
    };

    auto extract_bool = [&](const std::string& key) -> bool {
        std::string search = "\"" + key + "\":";
        auto pos = content.find(search);
        if (pos == std::string::npos) return false;
        pos += search.size();
        while (pos < content.size() && content[pos] == ' ') ++pos;
        return content.substr(pos, 4) == "true";
    };

    auto extract_string = [&](const std::string& key) -> std::string {
        std::string search = "\"" + key + "\":\"";
        auto pos = content.find(search);
        if (pos == std::string::npos) return "";
        pos += search.size();
        std::string val;
        while (pos < content.size() && content[pos] != '"') {
            val += content[pos++];
        }
        return val;
    };

    // Absent in version 1 segments, which is why 0 means "too old to read".
    out.format_version = static_cast<uint32_t>(extract_uint64("format_version"));
    out.start_ts_ns  = extract_uint64("start_ts_ns");
    out.end_ts_ns    = extract_uint64("end_ts_ns");
    out.row_count    = extract_uint64("row_count");
    out.first_price  = extract_uint64("first_price");
    out.has_raw_qty  = extract_bool("has_raw_qty");
    // Missing in segments written before sequence numbers were assigned; 0 is then correct,
    // not a fallback.
    out.max_sequence_number = extract_uint64("max_sequence_number");
    // Absent in older segments, and 0 then means "unknown", not "position zero".
    out.wal_identity    = extract_uint64("wal_identity");
    out.wal_file_index  = static_cast<uint32_t>(extract_uint64("wal_file_index"));
    out.wal_byte_offset = extract_uint64("wal_byte_offset");
    // Absent before #165 part 2a, and 0 then: sealed before any epoch a checkpoint can name.
    out.seal_epoch      = extract_uint64("seal_epoch");
    out.write_order     = extract_uint64("write_order");
    // Absent before #184, and then unknown: a start falls back to max_sequence_number.
    const auto own_origin = find_uint64("own_origin");
    const auto own_max    = find_uint64("own_max_sequence");
    out.has_own_max      = own_origin.has_value() && own_max.has_value();
    out.own_origin       = static_cast<uint16_t>(own_origin.value_or(0));
    out.own_max_sequence = own_max.value_or(0);
    out.has_received_rows = out.has_own_max && extract_bool("received_rows");
    out.symbol       = extract_string("symbol");
    out.exchange     = extract_string("exchange");
    // Both absent before #166. Then the recorded end WAS the last row's time - the number replay's
    // fallback has always compared with - so it is carried over as that, before any repair moves
    // the end to the rows' maximum.
    out.time_range_is_rows = extract_string("time_range") == "rows";
    out.last_row_ts_ns     = find_uint64("last_row_ts_ns").value_or(out.end_ts_ns);
    // Absent unless a merge wrote the segment (#165 part 2b).
    out.merge_level = static_cast<uint32_t>(extract_uint64("merge_level"));
    // Absent before #47, and then unknown: the book at an instant reads such a segment always. A
    // pair that does not parse is unknown too, never an empty set - an empty set would skip it.
    {
        auto set = std::make_shared<LevelSet>();
        if (LevelSet::from_hex(extract_string("bid_levels"), set->bid) &&
            LevelSet::from_hex(extract_string("ask_levels"), set->ask)) {
            out.levels = std::move(set);
        } else {
            out.levels = nullptr;
        }
    }
    // Absent before #47 step 2, and then unknown: a scan with a price condition reads the segment.
    // A range that does not parse, or whose ends are the wrong way round, is unknown too - never a
    // range that would leave the segment unread.
    {
        const auto lo = find_int64("min_price");
        const auto hi = find_int64("max_price");
        out.has_price_range = lo.has_value() && hi.has_value() && *lo <= *hi;
        out.min_price = out.has_price_range ? *lo : 0;
        out.max_price = out.has_price_range ? *hi : 0;
    }
    if (inputs != nullptr) {
        inputs->clear();
        const std::string list = "\"compacted_from\":[";
        auto pos = content.find(list);
        if (pos != std::string::npos) pos += list.size();
        while (pos != std::string::npos && pos < content.size() && content[pos] == '{') {
            const auto close = content.find('}', pos);
            if (close == std::string::npos) break;
            const std::string_view obj(content.data() + pos, close - pos + 1);
            auto number = [&](std::string_view key) -> uint64_t {
                const std::string search = "\"" + std::string(key) + "\":";
                auto at = obj.find(search);
                if (at == std::string_view::npos) return 0;
                at += search.size();
                uint64_t val = 0;
                while (at < obj.size() && obj[at] >= '0' && obj[at] <= '9') {
                    val = val * 10 + static_cast<uint64_t>(obj[at] - '0');
                    ++at;
                }
                return val;
            };
            SegmentInput in;
            const std::string dir_key = "\"dir\":\"";
            if (auto at = obj.find(dir_key); at != std::string_view::npos) {
                at += dir_key.size();
                const auto end = obj.find('"', at);
                if (end != std::string_view::npos) in.dir_name = std::string(obj.substr(at, end - at));
            }
            in.wal_identity    = number("identity");
            in.wal_file_index  = static_cast<uint32_t>(number("file"));
            in.wal_byte_offset = number("offset");
            in.seal_epoch      = number("epoch");
            in.write_order     = number("order");
            in.row_count       = number("rows");
            in.start_ts_ns     = number("from");
            in.end_ts_ns       = number("to");
            if (!in.dir_name.empty()) inputs->push_back(std::move(in));
            pos = close + 1;
            if (pos < content.size() && content[pos] == ',') ++pos;
        }
    }

    // Validate: must have at least start_ts_ns and row_count
    return out.row_count > 0 || out.start_ts_ns > 0;
}

// ── append ────────────────────────────────────────────────────────────────────

void ColumnarStore::append(const SnapshotRow& row) {
    // A row appended alone counts as this store's own (#184) - the C API's, which has no mesh, and a
    // merge's, whose answer set_own_max() gives instead. Counted as someone else's, a start would
    // continue the counter from too low a number and hand one out twice.
    append_row(row, row.sequence_number);
}

void ColumnarStore::append_row(const SnapshotRow& row, uint64_t own_seq) {
    // Determine segment boundary (round down to segment duration)
    uint64_t seg_start = (row.timestamp_ns / segment_duration_ns_) * segment_duration_ns_;

    if (!has_active_segment_) {
        // Start first segment
        active_segment_start_ = seg_start;
        // Only reset symbol_/exchange_ if they haven't been set externally
        // (set_symbol_exchange() allows the C API to inject them).
        if (symbol_.empty() && exchange_.empty()) {
            symbol_   = "";
            exchange_ = "";
        }
        has_active_segment_ = true;
        active_min_ts_      = row.timestamp_ns;
        active_max_ts_      = row.timestamp_ns;
        active_row_count_   = 0;
        active_has_raw_qty_ = false;
        price_buf_.clear();
        qty_buf_.clear();
        ts_buf_.clear();
        cnt_buf_.clear();
        side_buf_.clear();
        level_buf_.clear();
        seq_buf_.clear();
    } else if (row.timestamp_ns >= active_segment_start_ + segment_duration_ns_) {
        // Roll over to a new segment. The meta must be kept: this store has no
        // reference to the index queries read, and discarding it left the segment
        // on disk and invisible to every SELECT until the next open_existing().
        auto rolled = flush_segment();
        if (rolled.has_value()) {
            OB_LOG_DEBUG("columnar",
                         "Segment rolled over: dir=%s rows=%llu, meta queued for merge",
                         rolled->dir_path.c_str(),
                         static_cast<unsigned long long>(rolled->row_count));
            std::unique_lock<std::shared_mutex> lock(index_mtx_);
            rolled_segments_.push_back(std::move(rolled.value()));
        }
        active_segment_start_ = seg_start;
        has_active_segment_   = true;
        active_min_ts_        = row.timestamp_ns;
        active_max_ts_        = row.timestamp_ns;
        active_row_count_     = 0;
        active_has_raw_qty_   = false;
        price_buf_.clear();
        qty_buf_.clear();
        ts_buf_.clear();
        cnt_buf_.clear();
        side_buf_.clear();
        level_buf_.clear();
        seq_buf_.clear();
    }

    // What the segment will say it covers (#166). Rows arrive in the order they were written, and
    // that is time order only while the server stamps every one: a client giving its own event
    // times (#105) can send them in any order, and a multi-master node applies a peer's record,
    // stamped by the peer, after a later one of its own. A row that arrives out of order and is
    // still appended here - one from an earlier period is, because only a later period rolls the
    // segment over - has to be inside the range queries prune by and retention deletes by.
    if (row.timestamp_ns < active_min_ts_) active_min_ts_ = row.timestamp_ns;
    if (row.timestamp_ns > active_max_ts_) active_max_ts_ = row.timestamp_ns;

    // Accumulate into buffers
    price_buf_.push_back(row.price);
    qty_buf_.push_back(row.quantity);
    ts_buf_.push_back(row.timestamp_ns);
    cnt_buf_.push_back(row.order_count);
    side_buf_.push_back(row.side);
    level_buf_.push_back(row.level_index);
    // Sequence numbers go through the zigzag-delta price codec, which is int64.
    // Real sequences stay far below 2^63; the cast is explicit so this does not
    // read as an oversight.
    seq_buf_.push_back(static_cast<int64_t>(row.sequence_number));
    ++active_row_count_;

    // Whether qty takes the codec's raw fallback: at or past 2^60 - 1, the value the marker spells
    // (#198).
    static constexpr uint64_t kFallbackMarker = (1ULL << 60) - 1;
    if (row.quantity >= kFallbackMarker) {
        active_has_raw_qty_ = true;
    }
    // After any rollover above, so the number is the segment's the row is in.
    active_own_max_ = std::max(active_own_max_, own_seq);
}

namespace {

/// One field of each row of a block, as an iterator `vector::insert()` takes (#284): a column grows by its
/// values, each constructed where it stays. resize() zeroed a tile before it was written, and on the m9g.xlarge
/// glibc zeroes with its generic memset - 1.1-1.5% of the node's samples under #190's ingest after #281.
template <typename T, auto Field>
class FieldOfRows {
public:
    using iterator_category = std::random_access_iterator_tag;
    using value_type        = T;
    using difference_type   = std::ptrdiff_t;
    using pointer           = void;
    using reference         = T;

    FieldOfRows() = default;
    explicit FieldOfRows(const SnapshotRow* row) : row_(row) {}

    T operator*() const { return static_cast<T>(row_->*Field); }
    T operator[](difference_type n) const { return static_cast<T>(row_[n].*Field); }
    FieldOfRows& operator++() { ++row_; return *this; }
    FieldOfRows operator++(int) { FieldOfRows was = *this; ++row_; return was; }
    FieldOfRows& operator--() { --row_; return *this; }
    FieldOfRows operator--(int) { FieldOfRows was = *this; --row_; return was; }
    FieldOfRows& operator+=(difference_type n) { row_ += n; return *this; }
    FieldOfRows& operator-=(difference_type n) { row_ -= n; return *this; }
    friend FieldOfRows operator+(FieldOfRows i, difference_type n) { return i += n; }
    friend FieldOfRows operator+(difference_type n, FieldOfRows i) { return i += n; }
    friend FieldOfRows operator-(FieldOfRows i, difference_type n) { return i -= n; }
    friend difference_type operator-(const FieldOfRows& a, const FieldOfRows& b) { return a.row_ - b.row_; }
    friend bool operator==(const FieldOfRows& a, const FieldOfRows& b) { return a.row_ == b.row_; }
    friend auto operator<=>(const FieldOfRows& a, const FieldOfRows& b) { return a.row_ <=> b.row_; }

private:
    const SnapshotRow* row_{nullptr};
};

/// The `n` rows from `from` appended to `column`, by the one field of theirs it holds.
template <auto Field, typename T>
void append_field(std::vector<T>& column, const SnapshotRow* from, size_t n) {
    column.insert(column.end(), FieldOfRows<T, Field>(from), FieldOfRows<T, Field>(from + n));
}

}  // namespace

void ColumnarStore::append_block(const RowBlock& block) {
    const std::vector<SnapshotRow>& rows = block.rows;
    if (rows.empty()) return;
    // The first row opens the segment, or rolls it over, as it would on its own - through the path
    // that counts a row as own, so the block's own highest is what counts instead, set on whichever
    // segment the rows end in (below). A block that rolls a segment over sets it on both: a start
    // takes the highest over all of a symbol's segments, so it is the same number either way.
    const auto own_seq_of = [&block](const SnapshotRow& r) -> uint64_t {
        return block.all_own ? r.sequence_number : 0;
    };
    append_row(rows.front(), own_seq_of(rows.front()));
    if (block.max_ts_ns >= active_segment_start_ + segment_duration_ns_) {
        // A block of mixed rows cannot say which of its own rows went where, so the segment its
        // first row is in and the one its last is in both get its own highest.
        if (!block.all_own) active_own_max_ = std::max(active_own_max_, block.max_own_seq);
        // A row of a later period is in the block and rolls the segment over where it stands, so
        // the rest goes row by row. Rare: a block is one drain of one symbol - 100 ms of it at the
        // default interval - and a period is an hour.
        OB_LOG_DEBUG("columnar", "a block of %zu row(s) for %s.%s reaches past its segment's period; "
                                 "appended row by row",
                     rows.size(), symbol_.c_str(), exchange_.c_str());
        for (size_t i = 1; i < rows.size(); ++i) append_row(rows[i], own_seq_of(rows[i]));
        if (!block.all_own) active_own_max_ = std::max(active_own_max_, block.max_own_seq);
        return;
    }
    // Every other row stays in this segment - none is of a later period, and one of an earlier
    // period stays, as it does in append() - so the block's range is its rows' range here too.
    //
    // No quantity is tested for Simple8b's width, as append() tests each: flush_segment() records
    // a segment's quantities as raw when that flag says so *or* the encoder fell back, and the
    // encoder falls back for exactly the quantities append() tests - so the flag changes no byte
    // it writes. Found by the mutation table: dropping the test here was the one row it could not
    // kill.
    //
    // The columns grow a tile of rows at a time (#281): seven push_back()s a row loaded each column's end
    // from the store, compared it with the capacity and stored it back - for every row, the char column's
    // store keeping the compiler from holding any of them in a register - and that was most of
    // append_block()'s samples under #190's ingest. Each column takes the tile's values by one insert(),
    // constructed where they stay (#284) - a tile's resize() zeroed it first - and the seven passes over a
    // tile read it from the cache; a seal reserved the rows already.
    constexpr size_t kTile = 1024;
    const SnapshotRow* src = rows.data() + 1;
    for (size_t left = rows.size() - 1; left > 0;) {
        const size_t n = std::min(left, kTile);
        append_field<&SnapshotRow::price>(price_buf_, src, n);
        append_field<&SnapshotRow::quantity>(qty_buf_, src, n);
        append_field<&SnapshotRow::timestamp_ns>(ts_buf_, src, n);
        append_field<&SnapshotRow::order_count>(cnt_buf_, src, n);
        append_field<&SnapshotRow::side>(side_buf_, src, n);
        append_field<&SnapshotRow::level_index>(level_buf_, src, n);
        append_field<&SnapshotRow::sequence_number>(seq_buf_, src, n);
        src  += n;
        left -= n;
    }
    active_row_count_ += rows.size() - 1;
    if (block.min_ts_ns < active_min_ts_) active_min_ts_ = block.min_ts_ns;
    if (block.max_ts_ns > active_max_ts_) active_max_ts_ = block.max_ts_ns;
    // Every row is in this segment, so the block's own highest is the segment's.
    active_own_max_ = std::max(active_own_max_, block.max_own_seq);
}

void ColumnarStore::swap_buffers(ColumnBuffers& other) {
    if (has_active_segment_) {
        throw std::logic_error("ColumnarStore: buffers swapped under an active segment of " +
                               symbol_ + "." + exchange_);
    }
    price_buf_.swap(other.price);
    qty_buf_.swap(other.qty);
    ts_buf_.swap(other.ts);
    cnt_buf_.swap(other.cnt);
    side_buf_.swap(other.side);
    level_buf_.swap(other.level);
    seq_buf_.swap(other.seq);
}

void ColumnarStore::reserve_rows(size_t rows) {
    // Without an active segment the buffers still hold the last written one's rows, which the next
    // append() clears - so they are not what the room is added to.
    const size_t base = has_active_segment_ ? price_buf_.size() : 0;
    price_buf_.reserve(base + rows);
    qty_buf_.reserve(base + rows);
    ts_buf_.reserve(base + rows);
    cnt_buf_.reserve(base + rows);
    side_buf_.reserve(base + rows);
    level_buf_.reserve(base + rows);
    seq_buf_.reserve(base + rows);
}


namespace {

/// Total order for the segment index.
///
/// Ordering by start_ts_ns alone is a partial order: two segments can share a start
/// timestamp, and std::sort is not stable, so their relative position was whatever
/// the implementation happened to produce. Scan output order then varied between
/// runs on identical data, and a TTL property test comparing surviving segments
/// element-wise failed roughly one run in three with `304 == 303` — two segments
/// with the same start, tie-broken differently on each side of the comparison.
/// dir_path is unique per segment, so this is a total order.
bool segment_order_less(const SegmentMeta& a, const SegmentMeta& b) {
    if (a.start_ts_ns != b.start_ts_ns) return a.start_ts_ns < b.start_ts_ns;
    if (a.end_ts_ns != b.end_ts_ns) return a.end_ts_ns < b.end_ts_ns;
    return a.dir_path < b.dir_path;
}

} // anonymous namespace

bool ColumnarStore::insert_locked(SegmentMeta meta) {
    if (!indexed_dirs_.insert(meta.dir_path).second) return false;
    // Includes segments installed from a snapshot. Later local writes follow them.
    auto seen = write_order_->load(std::memory_order_relaxed);
    while (seen < meta.write_order &&
           !write_order_->compare_exchange_weak(seen, meta.write_order, std::memory_order_relaxed)) {}
    // A slot of its own, whatever the meta carried: an entry is a segment as indexed now, and one
    // that comes back - retention returning a segment it could not remove - starts empty (#220).
    meta.decoded = decoded_budget_ ? std::make_shared<DecodedColumns>(decoded_budget_) : nullptr;
    SymbolIndex& si = by_symbol_[index_key(meta.symbol, meta.exchange)];
    si.index_rank(meta.write_order);
    // A range that ends before it starts - a segment #166's repair could not read - is as wide as
    // nothing, and is found by its start as it always was.
    const uint64_t width =
        meta.end_ts_ns > meta.start_ts_ns ? meta.end_ts_ns - meta.start_ts_ns : 0;
    const auto bits = static_cast<unsigned>(std::bit_width(width));
    auto tier = std::lower_bound(si.tiers.begin(), si.tiers.end(), bits,
                                 [](const WidthTier& t, unsigned b) { return t.width_bits < b; });
    if (tier == si.tiers.end() || tier->width_bits != bits) {
        tier = si.tiers.insert(tier, WidthTier{bits, {}, 0});
    }
    if (width > tier->widest_ns) tier->widest_ns = width;
    // Almost always the end: a tick's segment starts after the ones before it. Out-of-order rows
    // (#166) can start one earlier, and then it goes where the order says.
    auto& v = tier->segments;
    if (v.empty() || !segment_order_less(meta, v.back())) {
        v.push_back(std::move(meta));
    } else {
        v.insert(std::upper_bound(v.begin(), v.end(), meta, segment_order_less), std::move(meta));
    }
    ++indexed_count_;
    return true;
}

bool ColumnarStore::erase_locked(const SegmentMeta& meta) {
    const auto it = by_symbol_.find(index_key(meta.symbol, meta.exchange));
    if (it == by_symbol_.end()) return false;
    const uint64_t width =
        meta.end_ts_ns > meta.start_ts_ns ? meta.end_ts_ns - meta.start_ts_ns : 0;
    const auto bits = static_cast<unsigned>(std::bit_width(width));
    auto& tiers = it->second.tiers;
    const auto tier = std::lower_bound(tiers.begin(), tiers.end(), bits,
                                       [](const WidthTier& t, unsigned b) { return t.width_bits < b; });
    if (tier == tiers.end() || tier->width_bits != bits) return false;
    auto& v = tier->segments;
    const auto pos = std::lower_bound(v.begin(), v.end(), meta, segment_order_less);
    if (pos == v.end() || pos->dir_path != meta.dir_path) return false;
    // Its summaries go with it: a file that leaves with its directory is no summary to start from.
    drop_summaries_in_locked(it->second, meta.dir_path);
    it->second.erase_rank(pos->write_order);
    indexed_dirs_.erase(pos->dir_path);
    v.erase(pos);
    --indexed_count_;
    if (v.empty()) tiers.erase(tier);
    return true;
}

ColumnarStore::PartitionView ColumnarStore::partition_view(std::string_view symbol,
                                                           std::string_view exchange,
                                                           uint64_t end_from,
                                                           uint64_t end_to) const {
    PartitionView view;
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return view;
    const auto& tiers = it->second.tiers;
    auto by_start = [](const SegmentMeta& m, uint64_t at) { return m.start_ts_ns < at; };

    // The members: a segment that ends in the range starts no earlier than the range's start less
    // the widest segment of its tier, so each tier is searched in that window, as a scan's is.
    bool any = false;
    uint64_t lo = UINT64_MAX;
    uint64_t hi = 0;
    for (const WidthTier& tier : tiers) {
        const auto& v = tier.segments;
        const uint64_t from = end_from > tier.widest_ns ? end_from - tier.widest_ns : 0;
        for (auto i = std::lower_bound(v.begin(), v.end(), from, by_start);
             i != v.end() && i->start_ts_ns < end_to; ++i) {
            if (i->end_ts_ns < end_from || i->end_ts_ns >= end_to) continue;
            any = true;
            lo = std::min(lo, i->start_ts_ns);
            hi = std::max(hi, i->start_ts_ns);
        }
    }
    if (!any) return view;

    // And everything that starts where they do - the stretch of the time index they span,
    // which is where a segment of another partition can lie between two of them.
    for (const WidthTier& tier : tiers) {
        const auto& v = tier.segments;
        for (auto i = std::lower_bound(v.begin(), v.end(), lo, by_start);
             i != v.end() && i->start_ts_ns <= hi; ++i) {
            view.segments.push_back(*i);
        }
    }
    std::sort(view.segments.begin(), view.segments.end(), segment_order_less);
    view.member.reserve(view.segments.size());
    for (const SegmentMeta& m : view.segments) {
        view.member.push_back(m.end_ts_ns >= end_from && m.end_ts_ns < end_to);
    }
    return view;
}

std::vector<size_t> ColumnarStore::write_permutation(std::span<const SegmentMeta> inputs) {
    const auto by_write = [](const SegmentMeta& a, const SegmentMeta& b) {
        return a.write_order < b.write_order;
    };
    if (std::is_sorted(inputs.begin(), inputs.end(), by_write)) return {};
    std::vector<size_t> indices;
    indices.reserve(inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) indices.push_back(i);
    std::stable_sort(indices.begin(), indices.end(), [&](size_t a, size_t b) {
        return by_write(inputs[a], inputs[b]);
    });
    OB_LOG_DEBUG("columnar", "restoring write order for %zu segments", indices.size());
    return indices;
}

void ColumnarStore::SymbolIndex::index_rank(uint64_t rank) {
    // All-legacy inputs use the original time index. A legacy segment cannot
    // be inside an interval of positive ranks.
    if (rank == 0) return;
    constexpr size_t capacity = 64;
    auto group = write_groups.lower_bound(rank);
    if (group == write_groups.end()) {
        group = write_groups.emplace_hint(group, UINT64_MAX, std::vector<uint64_t>{});
    }
    if (group->second.size() == capacity) {
        auto& right = group->second;
        const auto middle = right.begin() + capacity / 2;
        const uint64_t bound = *std::prev(middle);
        auto left = write_groups.emplace_hint(group, bound, std::vector<uint64_t>(right.begin(), middle));
        right.erase(right.begin(), middle);
        if (rank <= bound) group = left;
        OB_LOG_DEBUG("columnar", "split write rank group at %llu, %zu groups",
                     static_cast<unsigned long long>(bound), write_groups.size());
    }
    auto& entries = group->second;
    if (entries.empty() || entries.back() <= rank) entries.push_back(rank);
    else entries.insert(std::upper_bound(entries.begin(), entries.end(), rank), rank);
}

void ColumnarStore::SymbolIndex::erase_rank(uint64_t rank) {
    if (rank == 0) return;
    for (auto group = write_groups.lower_bound(rank); group != write_groups.end(); ++group) {
        auto& entries = group->second;
        const auto at = std::lower_bound(entries.begin(), entries.end(), rank);
        if (at != entries.end() && *at == rank) {
            entries.erase(at);
            if (entries.empty()) write_groups.erase(group);
            return;
        }
        // An equal boundary can have another copy in the following group.
        if (group->first > rank) break;
    }
    OB_LOG_ERROR("columnar", "cannot remove missing write rank %llu", static_cast<unsigned long long>(rank));
    throw std::logic_error("ColumnarStore: missing segment rank");
}

bool ColumnarStore::SymbolIndex::consecutive_writes(std::span<const SegmentMeta> inputs) const {
    if (inputs.empty()) return false;
    const auto [first, last] = std::minmax_element(
        inputs.begin(), inputs.end(),
        [](const SegmentMeta& a, const SegmentMeta& b) { return a.write_order < b.write_order; });
    // Old files retain their old range order. Keep the two generations separate.
    if (first->write_order == 0) return last->write_order == 0;
    // A time-adjacent run can straddle another partition's write. Count
    // live ranks, including all copies at either boundary, only up to the
    // first proof of a gap. The numerical distance between ranks is immaterial.
    OB_LOG_DEBUG("columnar", "checking %zu merge inputs, write rank groups=%zu",
                 inputs.size(), write_groups.size());
    size_t count = 0;
    for (auto group = write_groups.lower_bound(first->write_order); group != write_groups.end(); ++group) {
        const auto& entries = group->second;
        const auto lo = std::lower_bound(entries.begin(), entries.end(), first->write_order);
        const auto hi = std::upper_bound(lo, entries.end(), last->write_order);
        count += static_cast<size_t>(hi - lo);
        if (count > inputs.size()) return false;
        if (group->first > last->write_order) break;
    }
    return count == inputs.size();
}

bool ColumnarStore::consecutive_writes(std::span<const SegmentMeta> inputs) const {
    if (inputs.empty()) return false;
    std::shared_lock lock(index_mtx_);
    const auto& first = inputs.front();
    const auto it = by_symbol_.find(index_key(first.symbol, first.exchange));
    const bool consecutive = it != by_symbol_.end() && it->second.consecutive_writes(inputs);
    OB_LOG_DEBUG("columnar", "merge of %zu inputs for %s.%s consecutive=%d", inputs.size(),
                 first.symbol.c_str(), first.exchange.c_str(), static_cast<int>(consecutive));
    return consecutive;
}

ColumnarStore::ReplaceResult ColumnarStore::replace_segments(
        const std::vector<SegmentMeta>& inputs, SegmentMeta output,
        const std::function<bool(SegmentMeta&)>& publish) {
    ReplaceResult result;
    if (inputs.empty()) return result;
    // Kept past the lock, so the generation it names is not destroyed while the lock is held.
    std::shared_ptr<ReaderGeneration> before;
    const char* refused = nullptr;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        for (const SegmentMeta& in : inputs) {
            if (indexed_dirs_.count(in.dir_path) == 0) {
                result.outcome = Replaced::kInputGone;
                refused = "an input is no longer indexed";
                break;
            }
        }
        const auto it = refused ? by_symbol_.end()
                                : by_symbol_.find(index_key(output.symbol, output.exchange));
        if (!refused && it == by_symbol_.end()) {
            result.outcome = Replaced::kInputGone;
            refused = "the symbol is no longer indexed";
        }
        if (!refused) {
            // Every segment from the first input to the last, in time-index order, and the segments
            // just before and after them.
            std::vector<const SegmentMeta*> stretch;
            const SegmentMeta* prev = nullptr;
            const SegmentMeta* next = nullptr;
            for (const WidthTier& tier : it->second.tiers) {
                const auto& v = tier.segments;
                const auto first = std::lower_bound(v.begin(), v.end(), inputs.front(),
                                                    segment_order_less);
                const auto past = std::upper_bound(v.begin(), v.end(), inputs.back(),
                                                   segment_order_less);
                if (first != v.begin()) {
                    const SegmentMeta* p = &*std::prev(first);
                    if (prev == nullptr || segment_order_less(*prev, *p)) prev = p;
                }
                if (past != v.end()) {
                    const SegmentMeta* n = &*past;
                    if (next == nullptr || segment_order_less(*n, *next)) next = n;
                }
                for (auto i = first; i < past; ++i) stretch.push_back(&*i);
            }
            std::sort(stretch.begin(), stretch.end(),
                      [](const SegmentMeta* a, const SegmentMeta* b) {
                          return segment_order_less(*a, *b);
                      });
            bool consecutive = stretch.size() == inputs.size();
            for (size_t i = 0; consecutive && i < inputs.size(); ++i) {
                consecutive = stretch[i]->dir_path == inputs[i].dir_path;
            }
            // Strictly between its neighbours by range, so the order does not come down to the
            // directory's name, which the publication below chooses.
            auto range_less = [](const SegmentMeta& a, const SegmentMeta& b) {
                return a.start_ts_ns < b.start_ts_ns ||
                       (a.start_ts_ns == b.start_ts_ns && a.end_ts_ns < b.end_ts_ns);
            };
            if (!consecutive || !it->second.consecutive_writes(inputs)) {
                result.outcome = Replaced::kNotConsecutive;
                refused = "inputs are not consecutive in both range and write order";
            } else if ((prev != nullptr && !range_less(*prev, output)) ||
                       (next != nullptr && !range_less(output, *next))) {
                result.outcome = Replaced::kWouldMove;
                refused = "the merged range would not sort where the inputs were";
            } else if (!publish(output)) {
                result.outcome = Replaced::kPublishFailed;
                refused = "the merged segment could not be published";
            } else if (indexed_dirs_.count(output.dir_path) != 0) {
                // A rename that does not replace cannot land on an indexed directory, which exists.
                result.outcome = Replaced::kPublishFailed;
                refused = "the merged segment was published over an indexed directory";
                OB_LOG_ERROR("columnar", "merge of %zu segment(s) of %s.%s was published at %s, which "
                                         "is already indexed; the inputs stay",
                             inputs.size(), output.symbol.c_str(), output.exchange.c_str(),
                             output.dir_path.c_str());
            } else {
                // The merge carried its inputs' summaries into the output (engine_compaction.cpp):
                // the same files, now in its directory.
                std::unordered_set<std::string> input_dirs;
                for (const SegmentMeta& in : inputs) input_dirs.insert(in.dir_path);
                for (auto& [as_of, path] : it->second.summaries) {
                    const fs::path p(path);
                    if (input_dirs.count(p.parent_path().string()) == 0) continue;
                    const fs::path moved = fs::path(output.dir_path) / p.filename();
                    std::error_code ec;
                    if (fs::exists(moved, ec)) path = moved.string();
                }
                // And the best tracks beside them (#243). One the merge did not carry stays at its
                // input's path, and leaves the index with that input below.
                for (auto& [as_of, track] : it->second.tracks) {
                    const fs::path p(track.path);
                    if (input_dirs.count(p.parent_path().string()) == 0) continue;
                    const fs::path moved = fs::path(output.dir_path) / p.filename();
                    std::error_code ec;
                    if (fs::exists(moved, ec)) track.path = moved.string();
                }
                for (const SegmentMeta& in : inputs) erase_locked(in);
                insert_locked(output);
                auto fresh = std::make_shared<ReaderGeneration>();
                reader_generation_->next = fresh;
                before = std::move(reader_generation_);
                reader_generation_ = std::move(fresh);
                result.readers_before = before;
                result.outcome = Replaced::kYes;
            }
        }
    }
    if (refused != nullptr) {
        OB_LOG_DEBUG("columnar", "merge of %zu segment(s) of %s.%s into %s not published: %s",
                     inputs.size(), output.symbol.c_str(), output.exchange.c_str(),
                     output.dir_path.c_str(), refused);
    } else {
        OB_LOG_DEBUG("columnar", "published %s, the merge of %zu segment(s) of %s.%s, %llu row(s)",
                     output.dir_path.c_str(), inputs.size(), output.symbol.c_str(),
                     output.exchange.c_str(), static_cast<unsigned long long>(output.row_count));
    }
    return result;
}

std::vector<SegmentMeta> ColumnarStore::index() const {
    std::vector<SegmentMeta> all;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        all.reserve(indexed_count_);
        for (const auto& [key, si] : by_symbol_) {
            for (const auto& tier : si.tiers) {
                all.insert(all.end(), tier.segments.begin(), tier.segments.end());
            }
        }
    }
    std::sort(all.begin(), all.end(), segment_order_less);
    return all;
}

bool ColumnarStore::is_dotted_key(const std::string& key, std::string_view dotted) {
    // symbol NUL exchange here, symbol '.' exchange there: the same length, and equal but for that.
    if (key.size() != dotted.size()) return false;
    const size_t nul = key.find('\0');
    if (nul == std::string::npos || dotted[nul] != '.') return false;
    const std::string_view k(key);
    return k.substr(0, nul) == dotted.substr(0, nul) && k.substr(nul + 1) == dotted.substr(nul + 1);
}

std::vector<SegmentMeta> ColumnarStore::segments_of(std::string_view dotted) const {
    std::vector<SegmentMeta> out;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        for (const auto& [key, si] : by_symbol_) {
            if (!is_dotted_key(key, dotted)) continue;
            for (const auto& tier : si.tiers) {
                out.insert(out.end(), tier.segments.begin(), tier.segments.end());
            }
        }
    }
    std::sort(out.begin(), out.end(), segment_order_less);
    return out;
}

bool ColumnarStore::holds_dotted(std::string_view dotted) const {
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    for (const auto& [key, si] : by_symbol_) {
        if (!is_dotted_key(key, dotted)) continue;
        if (!si.blocks.empty() || std::any_of(si.tiers.begin(), si.tiers.end(),
                                              [](const WidthTier& t) { return !t.segments.empty(); })) {
            return true;
        }
    }
    return false;
}

// ── flush_segment ─────────────────────────────────────────────────────────────

std::optional<SegmentMeta> ColumnarStore::flush_segment() {
    if (!has_active_segment_ || active_row_count_ == 0) {
        has_active_segment_ = false;
        return std::nullopt;
    }

    // Build segment directory path. Unique per segment rather than per span, so a second flush
    // covering the same event-time range is a second segment instead of a collision (#136).
    const std::string dir =
        create_unique_segment_dir(symbol_, exchange_, active_min_ts_, active_max_ts_);
    SegmentMeta meta = write_active_segment(dir);

    // A store on its own is its own index; one whose segments are handed to a combined store keeps
    // none (#165), because nothing would read them here.
    if (own_index_ == OwnIndex::kYes) {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        insert_locked(meta);
    }
    return meta;
}

void ColumnarStore::set_lineage(uint32_t merge_level, std::vector<SegmentInput> inputs,
                                uint64_t last_row_ts_ns) {
    has_lineage_         = true;
    lineage_level_       = merge_level;
    lineage_inputs_      = std::move(inputs);
    lineage_last_row_ts_ = last_row_ts_ns;
}

std::optional<SegmentMeta> ColumnarStore::flush_segment_into(const std::string& dir) {
    if (!has_active_segment_ || active_row_count_ == 0) {
        has_active_segment_ = false;
        return std::nullopt;
    }
    ensure_dirs(fs::path(dir).parent_path().string());
    std::error_code ec;
    if (!fs::create_directory(dir, ec)) {
        throw std::runtime_error("ColumnarStore: cannot create '" + dir + "' for a merged segment: " +
                                 (ec ? ec.message() : std::string("it already exists")));
    }
    return write_active_segment(dir);
}

// columns.v3 (segment format 3); its layout is described with its reader below.
namespace {

constexpr char kColumnsMagic[4] = {'O', 'B', 'S', '3'};
constexpr size_t kColumns = 7;
constexpr const char* kColumnNames[kColumns] = {"ts", "price", "qty", "cnt", "side", "level", "seq"};
constexpr QueryColumn kColumnIds[kColumns] = {
    QueryColumn::TimestampNs, QueryColumn::Price, QueryColumn::Quantity, QueryColumn::OrderCount,
    QueryColumn::Side,        QueryColumn::Level, QueryColumn::SequenceNumber};
/// No directory is longer: the magic, a 64-bit varint, the count, and seven entries at their widest.
constexpr size_t kColumnsHeaderMax = 4 + 10 + 1 + kColumns * (1 + 10 + 4);
static_assert(kColumns == DecodedColumns::kSlots,
              "a segment's held columns are format 3's, slot for slot (#220)");

}  // namespace

void ColumnarStore::write_columns_v3(const std::string& dir) {
    const size_t n = ts_buf_.size();
    // Every column as uint64: the two signed ones reinterpreted, as column_codec.hpp takes them,
    // and the narrow ones widened.
    thread_local std::vector<uint64_t> cnt, side, level;
    cnt.assign(cnt_buf_.begin(), cnt_buf_.end());
    side.assign(side_buf_.begin(), side_buf_.end());
    level.assign(level_buf_.begin(), level_buf_.end());
    const std::array<std::span<const uint64_t>, 7> columns = {
        std::span<const uint64_t>(ts_buf_),
        std::span<const uint64_t>(reinterpret_cast<const uint64_t*>(price_buf_.data()), price_buf_.size()),
        std::span<const uint64_t>(qty_buf_),
        std::span<const uint64_t>(cnt),
        std::span<const uint64_t>(side),
        std::span<const uint64_t>(level),
        std::span<const uint64_t>(reinterpret_cast<const uint64_t*>(seq_buf_.data()), seq_buf_.size()),
    };
    // The encodings this store's last segment chose, unless it is time to look again (design §3).
    const bool search = !has_last_choice_ || segments_since_search_ + 1 >= segment_format_.search_every;

    thread_local std::array<std::string, 7> blocks;
    std::array<column_codec::Choice, 7> chosen{};
    for (size_t c = 0; c < columns.size(); ++c) {
        if (columns[c].size() != n) {
            throw std::logic_error("ColumnarStore: a column of " + std::to_string(columns[c].size()) +
                                   " values in a segment of " + std::to_string(n) + " rows");
        }
        column_codec::EncodeOptions options = segment_format_.search;
        options.hint = search ? nullptr : &last_choice_[c];
        options.steps = segment_format_.version == kColumnarFormatV4;   // a hint of steps past it in 3
        blocks[c].clear();
        chosen[c] = column_codec::encode(columns[c], options, blocks[c]);
        last_choice_[c] = chosen[c].encoding;
    }
    has_last_choice_ = true;
    segments_since_search_ = search ? 0 : segments_since_search_ + 1;

    std::string file(kColumnsMagic, sizeof kColumnsMagic);
    column_codec::put_varint(file, n);
    file.push_back(static_cast<char>(kColumns));
    for (size_t c = 0; c < kColumns; ++c) {
        file.push_back(static_cast<char>(c));
        column_codec::put_varint(file, blocks[c].size());
        const uint32_t crc = crc32c(blocks[c].data(), blocks[c].size());
        file.append(reinterpret_cast<const char*>(&crc), sizeof crc);   // little-endian hosts only
    }
    for (const std::string& block : blocks) file += block;
    // What this thread keeps for the next seal is bounded as the codec bounds its own: a seal's
    // columns fit, and a segment an embedding application sealed after an hour does not stay.
    const auto keep_small = [](auto& buffer) {
        using Buffer = std::remove_reference_t<decltype(buffer)>;
        if (buffer.capacity() * sizeof(typename Buffer::value_type) > column_codec::kEncodeBufferKept) {
            Buffer().swap(buffer);
        }
    };
    keep_small(cnt);
    keep_small(side);
    keep_small(level);
    for (std::string& block : blocks) keep_small(block);
    write_file_checked(dir + "/" + kColumnsV3File, file.data(), file.size());

    // How the encodings were chosen: as the last segment's, by a search, or by one over the columns'
    // first values (#287).
    char searched[64] = "searched";
    const size_t sample = segment_format_.search.sample;
    if (search && sample > 0 && n > sample) {
        std::snprintf(searched, sizeof searched, "searched over the first %zu values", sample);
    }
    OB_LOG_DEBUG("columnar",
                 "Segment %s: %zu rows in %zu bytes of columns (%s): ts %s %zu, price %s %zu, "
                 "qty %s %zu, cnt %s %zu, side %s %zu, level %s %zu, seq %s %zu",
                 dir.c_str(), n, file.size(), search ? searched : "as the last segment",
                 chosen[0].encoding.name().c_str(), chosen[0].bytes, chosen[1].encoding.name().c_str(),
                 chosen[1].bytes, chosen[2].encoding.name().c_str(), chosen[2].bytes,
                 chosen[3].encoding.name().c_str(), chosen[3].bytes, chosen[4].encoding.name().c_str(),
                 chosen[4].bytes, chosen[5].encoding.name().c_str(), chosen[5].bytes,
                 chosen[6].encoding.name().c_str(), chosen[6].bytes);
}

SegmentMeta ColumnarStore::write_active_segment(const std::string& dir) {
    // The range this segment records is its rows' - the earliest and the latest timestamp - and
    // not the period it belongs to and its last row, which is what it was until #166. The two
    // agree only while rows arrive in time order; when they did not, a query skipped rows this
    // segment held (measured: `OK` and nothing, for a row a `SELECT` of everything returned) and
    // retention deleted a row one second old with a two-day-old one written after it.
    const uint64_t first_ts = active_min_ts_;
    const uint64_t last_ts  = active_max_ts_;

    // A write that fails part-way leaves no directory behind (#160): the exception goes to the
    // flush, the rows stay in memory, and the next flush writes a new segment - so a half-written
    // one would only be litter, and litter a later scan could mistake for data.
    struct PartialSegment {
        const std::string& dir;
        bool complete{false};
        ~PartialSegment() {
            if (complete) return;
            std::error_code ec;
            fs::remove_all(dir, ec);
            OB_LOG_DEBUG("columnar", "removed the partly written segment %s%s", dir.c_str(),
                         ec ? " (and could not remove all of it)" : "");
        }
    } partial{dir, false};

    uint64_t first_price = 0;
    bool raw_qty = active_has_raw_qty_;
    if (columns_in_one_file(segment_format_.version)) {
        write_columns_v3(dir);
        // What format 2 records beside its columns, kept in meta.json for what reads it: the first
        // price, zigzagged, and whether a quantity is too wide for a Simple8b word - from the
        // quantities themselves, since append_block() leaves that to the seal (#165 part 2a).
        if (!price_buf_.empty()) {
            first_price = encode_prices(std::span<const int64_t>(price_buf_.data(), 1))[0];
        }
        constexpr uint64_t kSimple8bMarker = (uint64_t{1} << 60) - 1;
        raw_qty = raw_qty || std::any_of(qty_buf_.begin(), qty_buf_.end(),
                                         [](uint64_t q) { return q >= kSimple8bMarker; });
    } else {
        // Encode price column: delta + zigzag
        auto encoded_prices = encode_prices(price_buf_);

        // Encode qty column: Simple8b
        auto qty_result = encode_simple8b(qty_buf_);

        // Write price.col
        {
            write_file_checked(dir + "/price.col", encoded_prices.data(), encoded_prices.size() * sizeof(uint64_t));
        }

        // Write qty.col
        {
            write_file_checked(dir + "/qty.col", qty_result.words.data(), qty_result.words.size() * sizeof(uint64_t));
        }

        // Write ts.col (raw uint64)
        {
            write_file_checked(dir + "/ts.col", ts_buf_.data(), ts_buf_.size() * sizeof(uint64_t));
        }

        // Write cnt.col (raw uint32)
        {
            write_file_checked(dir + "/cnt.col", cnt_buf_.data(), cnt_buf_.size() * sizeof(uint32_t));
        }

        // Write side.col (raw uint8, one byte per row)
        {
            write_file_checked(dir + "/side.col", side_buf_.data(), side_buf_.size() * sizeof(uint8_t));
        }

        // Write level.col (raw uint16)
        {
            write_file_checked(dir + "/level.col", level_buf_.data(), level_buf_.size() * sizeof(uint16_t));
        }

        // Write seq.col (zigzag-delta, then Simple8b bit-packing).
        //
        // Two stages, and both are needed. Zigzag-delta turns "5000000042" into a
        // small non-negative number, and handles a falling sequence, which happens in
        // multi-master mode when records from different nodes land in one segment.
        // Simple8b then packs those small values into shared 64-bit words. Without
        // the second stage the column costs a full 8 bytes per row regardless of how
        // small the deltas are, because encode_prices() returns one uint64 each —
        // measured at 8.00 B/row before this was added, 0.14 B/row after.
        {
            auto zigzag_seq = encode_prices(seq_buf_);
            auto packed_seq = encode_simple8b(zigzag_seq);
            write_file_checked(dir + "/seq.col", packed_seq.words.data(),
                               packed_seq.words.size() * sizeof(uint64_t));
        }
        first_price = encoded_prices.empty() ? 0 : encoded_prices[0];
        raw_qty = active_has_raw_qty_ || qty_result.has_fallback;
    }

    OB_LOG_DEBUG("columnar",
                 "Segment written: dir=%s rows=%zu range=[%llu, %llu] last=%llu",
                 dir.c_str(), static_cast<size_t>(active_row_count_),
                 static_cast<unsigned long long>(first_ts),
                 static_cast<unsigned long long>(last_ts),
                 static_cast<unsigned long long>(ts_buf_.back()));

    // Build SegmentMeta
    SegmentMeta meta{};
    meta.start_ts_ns        = first_ts;
    meta.end_ts_ns          = last_ts;
    meta.last_row_ts_ns     = ts_buf_.back();
    meta.time_range_is_rows = true;
    meta.row_count   = active_row_count_;
    meta.format_version = segment_format_.version;
    // first_price: store the zigzag-encoded first price as the anchor
    meta.first_price = first_price;
    meta.has_raw_qty = raw_qty;
    // Highest, not last: rows are appended in arrival order and a batch can hold numbers
    // from several origins, so the last one is not necessarily the largest.
    meta.max_sequence_number = 0;
    for (int64_t seq : seq_buf_) {
        if (seq > 0 && static_cast<uint64_t>(seq) > meta.max_sequence_number) {
            meta.max_sequence_number = static_cast<uint64_t>(seq);
        }
    }
    meta.symbol      = symbol_;
    meta.exchange    = exchange_;
    meta.dir_path    = dir;
    // The levels its rows are of (#47), from the columns just written - a seal's, a rollover's and a
    // merge's alike, since all three write through here.
    meta.levels = LevelSet::from_columns(side_buf_, level_buf_);
    if (meta.levels != nullptr) {
        OB_LOG_DEBUG("columnar", "Segment %s holds %zu bid and %zu ask level(s)", dir.c_str(),
                     LevelSet::count(meta.levels->bid), LevelSet::count(meta.levels->ask));
    } else {
        OB_LOG_DEBUG("columnar", "Segment %s has a row no level set can hold; its levels are "
                                 "unknown, and the book at an instant reads it always",
                     dir.c_str());
    }
    // And the range of its prices (#47 step 2), from the same rows: a seal's, a rollover's and a
    // merge's all come through here.
    if (!price_buf_.empty()) {
        const auto [lo, hi] = std::minmax_element(price_buf_.begin(), price_buf_.end());
        meta.has_price_range = true;
        meta.min_price = *lo;
        meta.max_price = *hi;
        OB_LOG_DEBUG("columnar", "Segment %s holds prices [%lld, %lld]", dir.c_str(),
                     static_cast<long long>(meta.min_price), static_cast<long long>(meta.max_price));
    }
    meta.wal_identity    = wal_identity_;
    meta.wal_file_index  = wal_file_index_;
    meta.wal_byte_offset = wal_byte_offset_;
    meta.seal_epoch      = seal_epoch_;
    // This node's own highest number here (#184), or a merge's inputs' answer for it.
    if (has_own_override_) {
        meta.has_own_max       = own_override_known_;
        meta.own_origin        = own_override_origin_;
        meta.own_max_sequence  = own_override_known_ ? own_override_max_ : 0;
        meta.has_received_rows = own_override_known_ && own_override_received_;
        has_own_override_      = false;
    } else {
        meta.has_own_max       = true;
        meta.own_origin        = own_origin_;
        meta.own_max_sequence  = active_own_max_;
        meta.has_received_rows = false;
    }
    if (has_lineage_) {
        // A merge's (#165 part 2b): the latest of its inputs' last rows, which the row appended
        // last need not be, and its level. The inputs go into meta.json only.
        meta.last_row_ts_ns = lineage_last_row_ts_;
        meta.merge_level    = lineage_level_;
        for (const auto& input : lineage_inputs_) {
            meta.write_order = std::max(meta.write_order, input.write_order);
        }
    } else {
        // Count segments, including every rollover within a single seal epoch.
        auto last = write_order_->load(std::memory_order_relaxed);
        do {
            if (last == UINT64_MAX) throw std::overflow_error("ColumnarStore: segment write order exhausted");
        } while (!write_order_->compare_exchange_weak(last, last + 1, std::memory_order_relaxed));
        meta.write_order = last + 1;
    }
    OB_LOG_DEBUG("columnar", "segment %s write order %llu", dir.c_str(),
                 static_cast<unsigned long long>(meta.write_order));

    // Write meta.json - last, so that a segment with one is a segment with all of its columns.
    write_meta_json(dir, meta, has_lineage_ ? &lineage_inputs_ : nullptr);
    partial.complete = true;
    has_lineage_ = false;
    lineage_inputs_.clear();

    // Reset active segment state
    has_active_segment_ = false;
    active_row_count_   = 0;
    active_has_raw_qty_ = false;
    active_own_max_     = 0;
    price_buf_.clear();
    qty_buf_.clear();
    ts_buf_.clear();
    cnt_buf_.clear();

    return meta;
}

// ── scan ──────────────────────────────────────────────────────────────────────

namespace {

/// Read a whole column file into `out`; false when the file is not there.
///
/// It replaces seven near-identical copies that each decided for themselves what a missing file
/// meant - four skipped the segment in silence, three logged first. With a read set the answer
/// depends on whether the caller asked for that column, so the decision moves to the caller and
/// this only reports.
template <typename T>
bool read_column_file(const std::string& dir, const char* name, std::vector<T>& out) {
    const std::string path = dir + "/" + name;
    std::ifstream f(path, std::ios::binary);
    if (!f.is_open()) return false;
    f.seekg(0, std::ios::end);
    const auto sz = static_cast<size_t>(f.tellg());
    f.seekg(0, std::ios::beg);
    out.resize(sz / sizeof(T));
    f.read(reinterpret_cast<char*>(out.data()), static_cast<std::streamsize>(sz));
    // What was read, not what was asked for: `out` may be a buffer an earlier read filled, and the
    // part a short read left would hold that read's values where a new vector held zeros.
    out.resize(static_cast<size_t>(f.gcount()) / sizeof(T));
    return true;
}

/// The buffers one segment read fills - the column files as read and the columns decoded - kept
/// from one read to the next (#49 step 2). A read allocated all eleven afresh and freed them at the
/// end, and in a process whose heap glibc trims after that free every page came back as a fault on
/// the next read: a store alone in a process scanned a segment of 100 000 rows in 6.3 ms, and in
/// 2.5 ms with the heap left untrimmed.
struct SegmentReadBuffers {
    std::vector<uint64_t> timestamps, enc_prices, enc_qtys, enc_seq, qtys, zigzag_seq;
    std::vector<int64_t>  prices, seqs;
    std::vector<uint32_t> counts;
    std::vector<uint8_t>  sides;
    std::vector<uint16_t> levels;
    std::vector<char>     file;   ///< a format-3 segment's columns.v3, as read
    /// What decoding format 3's blocks works in. Kept here rather than per thread, so that what
    /// the decoder grows to is inside the pool's budget too.
    column_codec::DecodeScratch scratch;

    size_t held_bytes() const {
        return file.capacity() + scratch.held_bytes() +
               (timestamps.capacity() + enc_prices.capacity() + enc_qtys.capacity() +
                enc_seq.capacity() + qtys.capacity() + zigzag_seq.capacity()) * sizeof(uint64_t) +
               (prices.capacity() + seqs.capacity()) * sizeof(int64_t) +
               counts.capacity() * sizeof(uint32_t) + sides.capacity() * sizeof(uint8_t) +
               levels.capacity() * sizeof(uint16_t);
    }
};

/// What the process keeps between reads, over every thread: a segment has at most
/// `compaction::kMaxRows` rows, 262 144, and every column of that many is 23 MB, so this is five
/// reads of the largest segments at once - four io threads and a merge.
constexpr size_t kReadBufferBudget = size_t{128} << 20;

/// The sets of buffers no read is using, shared by every thread rather than kept per thread: an
/// application embedding the engine can query from as many threads as it has, and what those keep
/// has to be bounded by something other than their number. A read takes a set - the one given back
/// last, whose pages are the likeliest to be warm - or a new one, and gives it back; a set that
/// would take the pool past its budget is freed instead. A read inside another's callback simply
/// takes a second set.
class ReadBufferPool {
public:
    /// Never destroyed: a thread still reading while statics are torn down must not find it gone.
    static ReadBufferPool& instance() {
        static ReadBufferPool* pool = new ReadBufferPool();
        return *pool;
    }

    std::unique_ptr<SegmentReadBuffers> take() {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (!free_.empty()) {
                Kept kept = std::move(free_.back());
                free_.pop_back();
                held_ -= kept.bytes;
                return std::move(kept.buffers);
            }
        }
        return std::make_unique<SegmentReadBuffers>();
    }

    void give(std::unique_ptr<SegmentReadBuffers> buffers) noexcept {
        const size_t bytes = buffers->held_bytes();
        std::unique_ptr<SegmentReadBuffers> freed;
        size_t held = 0;
        size_t budget = 0;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            budget = budget_;
            if (held_ + bytes > budget_) {
                freed = std::move(buffers);
                held = held_;
            } else {
                try {
                    free_.push_back(Kept{bytes, std::move(buffers)});
                    held_ += bytes;
                } catch (const std::exception&) {
                    freed = std::move(buffers);   // a list that could not grow keeps nothing new
                    held = held_;
                }
            }
        }
        if (freed) {
            try {
                OB_LOG_DEBUG("columnar", "freeing %zu bytes of segment-read buffers: the process "
                                         "keeps %zu of at most %zu between reads", bytes, held, budget);
            } catch (const std::exception&) {
                // A read's end is no place to fail from; the line is all that is lost.
            }
        }
    }   // `freed`, if anything, is given back to the allocator here - outside the lock

    size_t held() {
        std::lock_guard<std::mutex> lock(mtx_);
        return held_;
    }

    /// A new budget, and the sets it no longer holds freed.
    size_t set_budget(size_t bytes) {
        std::vector<Kept> dropped;
        size_t was = 0;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            was = budget_;
            budget_ = bytes;
            while (!free_.empty() && held_ > budget_) {
                held_ -= free_.front().bytes;
                dropped.push_back(std::move(free_.front()));
                free_.erase(free_.begin());
            }
        }
        return was;
    }

private:
    ReadBufferPool() = default;

    struct Kept {
        size_t bytes;
        std::unique_ptr<SegmentReadBuffers> buffers;
    };
    std::mutex        mtx_;
    std::vector<Kept> free_;
    size_t            held_ = 0;
    size_t            budget_ = kReadBufferBudget;
};

/// One read's set of buffers, taken from the pool for the length of the read.
class ReadBuffersLease {
public:
    ReadBuffersLease() : buffers_(ReadBufferPool::instance().take()) {}
    ~ReadBuffersLease() { ReadBufferPool::instance().give(std::move(buffers_)); }
    ReadBuffersLease(const ReadBuffersLease&) = delete;
    ReadBuffersLease& operator=(const ReadBuffersLease&) = delete;

    SegmentReadBuffers& buffers() { return *buffers_; }

private:
    std::unique_ptr<SegmentReadBuffers> buffers_;
};

}  // namespace

// ── Segment format 3: columns.v3 ─────────────────────────────────────────────
//
//   "OBS3"                  magic
//   varint                  the segment's rows
//   u8                      columns (7)
//   7 x (u8, varint, u32)   the directory: a column's id, its block's length, its block's CRC32C
//   ...                     the blocks, in the directory's order
//
// Ids: 0 ts, 1 price, 2 qty, 3 cnt, 4 side, 5 level, 6 seq; column_codec.hpp has the blocks.

namespace {

struct ColumnsDirectory {
    uint64_t rows{0};
    std::array<uint64_t, kColumns> offset{};
    std::array<uint64_t, kColumns> length{};
    std::array<uint32_t, kColumns> crc{};
    uint64_t total_bytes{0};   ///< the directory and every block: what the file's length must be
};

/// The directory at the head of `bytes`; false, and the reason, for bytes that do not begin with one.
bool parse_columns_header(std::span<const char> bytes, ColumnsDirectory& d, std::string& why) {
    if (bytes.size() < sizeof kColumnsMagic || std::memcmp(bytes.data(), kColumnsMagic, sizeof kColumnsMagic) != 0) {
        why = "does not begin with its magic";
        return false;
    }
    size_t at = sizeof kColumnsMagic;
    if (!column_codec::get_varint(bytes, at, d.rows) || at >= bytes.size()) {
        why = "is cut short in its header";
        return false;
    }
    const auto columns = static_cast<uint8_t>(bytes[at++]);
    if (columns != kColumns) {
        why = "has " + std::to_string(columns) + " columns where a segment has 7";
        return false;
    }
    std::array<bool, kColumns> seen{};
    std::array<uint8_t, kColumns> order{};
    std::array<uint64_t, kColumns> length{};
    std::array<uint32_t, kColumns> crc{};
    for (size_t i = 0; i < kColumns; ++i) {
        if (at >= bytes.size()) {
            why = "is cut short in its directory";
            return false;
        }
        const auto id = static_cast<uint8_t>(bytes[at++]);
        if (id >= kColumns || seen[id]) {
            why = "names a column twice, or one a segment does not have";
            return false;
        }
        seen[id] = true;
        order[i] = id;
        if (!column_codec::get_varint(bytes, at, length[i]) || bytes.size() - at < sizeof(uint32_t)) {
            why = "is cut short in its directory";
            return false;
        }
        std::memcpy(&crc[i], bytes.data() + at, sizeof(uint32_t));   // little-endian, as written
        at += sizeof(uint32_t);
    }
    uint64_t offset = at;
    for (size_t i = 0; i < kColumns; ++i) {
        if (length[i] > (uint64_t{1} << 48)) {   // no block of a segment is anywhere near this
            why = "declares a block longer than any segment holds";
            return false;
        }
        d.offset[order[i]] = offset;
        d.length[order[i]] = length[i];
        d.crc[order[i]] = crc[i];
        offset += length[i];
    }
    d.total_bytes = offset;
    return true;
}

enum class ColumnsLoad { kOk, kMissing, kBad };

/// `dir`'s columns.v3, the columns `columns` asks for decoded into `b`: each block checked against
/// its CRC32C and decoded to exactly `rows` values. kBad, and the reason, for a file that is not
/// what the store writes - a reader holds a format-3 segment to what it says of itself, since a
/// Simple8b word decodes into other numbers without a sound.
/// The least and the greatest of each run of `kTimeRangeRows` timestamps, two a run and in order, the last
/// run shorter (#288): a held timestamp column's ranges, worked out once where it is decoded to be held.
std::vector<uint64_t> time_ranges_of(std::span<const uint64_t> ts) {
    std::vector<uint64_t> ranges;
    ranges.reserve(2 * ((ts.size() + kTimeRangeRows - 1) / kTimeRangeRows));
    for (size_t from = 0; from < ts.size(); from += kTimeRangeRows) {
        const size_t to = std::min(ts.size(), from + kTimeRangeRows);
        uint64_t lo = ts[from];
        uint64_t hi = ts[from];
        for (size_t k = from + 1; k < to; ++k) {
            lo = std::min(lo, ts[k]);
            hi = std::max(hi, ts[k]);
        }
        ranges.push_back(lo);
        ranges.push_back(hi);
    }
    return ranges;
}

ColumnsLoad load_columns_v3(const std::string& dir, uint64_t rows, ColumnSet columns,
                            SegmentReadBuffers& b, std::string& why,
                            std::array<DecodedColumns::Column, kColumns>* fresh = nullptr,
                            ColumnArena* arena = nullptr) {
    std::ifstream f(dir + "/" + kColumnsV3File, std::ios::binary);
    if (!f.is_open()) return ColumnsLoad::kMissing;
    f.seekg(0, std::ios::end);
    const auto size = static_cast<size_t>(f.tellg());
    f.seekg(0, std::ios::beg);
    b.file.resize(size);
    f.read(b.file.data(), static_cast<std::streamsize>(size));
    if (static_cast<size_t>(f.gcount()) != size) {
        why = "could not be read whole";
        return ColumnsLoad::kBad;
    }
    const std::span<const char> file(b.file.data(), b.file.size());
    ColumnsDirectory d;
    if (!parse_columns_header(file, d, why)) return ColumnsLoad::kBad;
    if (d.rows != rows) {
        why = "holds " + std::to_string(d.rows) + " rows where its meta.json says " + std::to_string(rows);
        return ColumnsLoad::kBad;
    }
    if (d.total_bytes != file.size()) {
        why = "is " + std::to_string(file.size()) + " bytes where its directory says " +
              std::to_string(d.total_bytes);
        return ColumnsLoad::kBad;
    }
    const auto count = static_cast<size_t>(rows);
    for (size_t c = 0; c < kColumns; ++c) {
        if (!columns.has(kColumnIds[c])) continue;
        const auto block = file.subspan(static_cast<size_t>(d.offset[c]), static_cast<size_t>(d.length[c]));
        const uint32_t crc = crc32c(block.data(), block.size());
        if (crc != d.crc[c]) {
            char line[96];
            std::snprintf(line, sizeof line, "has column %s with checksum %08x where its directory says %08x",
                          kColumnNames[c], crc, d.crc[c]);
            why = line;
            return ColumnsLoad::kBad;
        }
        std::string reason;
        bool ok = false;
        if (fresh != nullptr) {
            // Into a column of its own, which the segment's slot can then hold (#220): the pool's
            // buffers are the next read's. Into a slot of the arena when it has one, memory a column
            // held before (#223); into a vector of its own when it has not.
            auto values = std::make_shared<ColumnValues>();
            const auto into = [&](auto type) {
                using T = decltype(type);
                std::vector<T>& heap = values->values.emplace<std::vector<T>>();
                ArenaBlock slot = arena != nullptr ? arena->allocate(count * sizeof(T)) : ArenaBlock{};
                if (!slot) return column_codec::decode_as(block, count, heap, b.scratch, &reason);
                if (!column_codec::decode_into(block, count, static_cast<T*>(slot.data()), b.scratch,
                                               &reason)) {
                    return false;
                }
                values->block = std::move(slot);
                values->count = count;
                return true;
            };
            switch (c) {
            case 0:  ok = into(uint64_t{}); break;
            case 1:  ok = into(int64_t{}); break;
            case 2:  ok = into(uint64_t{}); break;
            case 3:  ok = into(uint32_t{}); break;
            case 4:  ok = into(uint8_t{}); break;
            case 5:  ok = into(uint16_t{}); break;
            default: ok = into(int64_t{}); break;
            }
            // The timestamps' ranges, from the values just decoded (#288): what a read of this held
            // column passes over runs of rows by.
            if (ok && c == 0) values->time_ranges = time_ranges_of(values->as<uint64_t>());
            if (ok) (*fresh)[c] = std::move(values);
        } else {
            switch (c) {
            case 0:  ok = column_codec::decode_as(block, count, b.timestamps, b.scratch, &reason); break;
            case 1:  ok = column_codec::decode_as(block, count, b.prices, b.scratch, &reason); break;
            case 2:  ok = column_codec::decode_as(block, count, b.qtys, b.scratch, &reason); break;
            case 3:  ok = column_codec::decode_as(block, count, b.counts, b.scratch, &reason); break;
            case 4:  ok = column_codec::decode_as(block, count, b.sides, b.scratch, &reason); break;
            case 5:  ok = column_codec::decode_as(block, count, b.levels, b.scratch, &reason); break;
            default: ok = column_codec::decode_as(block, count, b.seqs, b.scratch, &reason); break;
            }
        }
        if (!ok) {
            why = std::string("has column ") + kColumnNames[c] + " that cannot be decoded: " + reason;
            return ColumnsLoad::kBad;
        }
    }
    return ColumnsLoad::kOk;
}

/// Whether `dir`'s columns.v3 holds `rows` rows by its directory and is as long as the directory
/// says - from the file's head alone, since the start asks it of every merged segment.
bool columns_v3_hold(const std::string& dir, uint64_t rows, std::string& why) {
    const std::string path = dir + "/" + kColumnsV3File;
    std::error_code ec;
    const auto size = fs::file_size(path, ec);
    if (ec) {
        why = std::string("has no ") + kColumnsV3File;
        return false;
    }
    std::ifstream f(path, std::ios::binary);
    std::array<char, kColumnsHeaderMax> head{};
    f.read(head.data(), static_cast<std::streamsize>(head.size()));
    ColumnsDirectory d;
    if (!parse_columns_header(std::span<const char>(head.data(), static_cast<size_t>(f.gcount())), d, why)) {
        why = std::string("its ") + kColumnsV3File + " " + why;
        return false;
    }
    if (d.rows != rows || d.total_bytes != size) {
        why = std::string("its ") + kColumnsV3File + " holds " + std::to_string(d.rows) + " row(s) in " +
              std::to_string(size) + " byte(s), where its directory says " + std::to_string(d.total_bytes) +
              " and its meta.json " + std::to_string(rows) + " row(s)";
        return false;
    }
    return true;
}

/// Whether a merged segment holds every row it says it does: what the start decides a merge cut
/// short by (#165 part 2b).
bool segment_holds_its_rows(const SegmentMeta& meta, std::string& why) {
    if (columns_in_one_file(meta.format_version)) return columns_v3_hold(meta.dir_path, meta.row_count, why);
    std::error_code ec;
    const auto ts_bytes = fs::file_size(fs::path(meta.dir_path) / "ts.col", ec);
    if (ec || ts_bytes != meta.row_count * sizeof(uint64_t)) {
        why = "its ts.col holds " + std::to_string(ec ? 0 : ts_bytes) + " byte(s) for " +
              std::to_string(meta.row_count) + " row(s)";
        return false;
    }
    return true;
}

/// A segment's timestamps, whatever its format; false when they cannot be read whole.
bool read_timestamps(const SegmentMeta& meta, std::vector<uint64_t>& ts) {
    if (columns_in_one_file(meta.format_version)) {
        SegmentReadBuffers b;
        std::string why;
        if (load_columns_v3(meta.dir_path, meta.row_count, ColumnSet{}.add(QueryColumn::TimestampNs), b,
                            why) != ColumnsLoad::kOk) {
            return false;
        }
        ts.swap(b.timestamps);
        return true;
    }
    return read_column_file(meta.dir_path, "ts.col", ts);
}

}  // namespace

size_t ColumnarStore::read_buffers_held() {
    return ReadBufferPool::instance().held();
}

void ColumnarStore::set_read_buffers_limit_for_test(size_t bytes) {
    const size_t was = ReadBufferPool::instance().set_budget(bytes);
    OB_LOG_INFO("columnar", "segment-read buffers: the process keeps at most %zu bytes (was %zu)",
                bytes, was);
}

void ColumnarStore::set_decoded_columns_budget(size_t bytes) {
    std::unique_lock<std::shared_mutex> lock(index_mtx_);
    decoded_budget_ = bytes > 0 ? std::make_shared<DecodedColumnsBudget>(bytes) : nullptr;
    // Every entry a new slot under the new budget, or none: a slot of the old one keeps its columns
    // only for the reads that copied it, and gives its bytes back to the budget it was charged to.
    size_t entries = 0;
    for (auto& [key, si] : by_symbol_) {
        for (auto& tier : si.tiers) {
            for (auto& meta : tier.segments) {
                meta.decoded = decoded_budget_ ? std::make_shared<DecodedColumns>(decoded_budget_)
                                               : nullptr;
                ++entries;
            }
        }
    }
    if (decoded_budget_) {
        OB_LOG_INFO("columnar", "decoded columns: held between queries within %zu bytes (%zu MiB); "
                                "%zu indexed segment(s) given a slot",
                    bytes, bytes >> 20, entries);
    } else {
        OB_LOG_INFO("columnar", "decoded columns: not held between queries (budget 0); every read "
                                "decodes what it reads");
    }
}

DecodedColumnsBudget::Stats ColumnarStore::decoded_columns_stats() const {
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    return decoded_budget_ ? decoded_budget_->stats()
                           : DecodedColumnsBudget::Stats{0, 0, 0, 0, 0, 0, ColumnArena::Stats{0, 0, 0, 0}};
}

namespace {

/// The columns one candidate's rows are emitted from: spans over the pool's buffers or over held
/// columns (#220), each the candidate's rows long or empty when it was not read - a format-2 column
/// cut short is padded with zeros before it gets here, as reading it row by row always padded it.
struct RowColumns {
    std::span<const uint64_t> ts;
    std::span<const int64_t>  price;
    std::span<const uint64_t> qty;
    std::span<const uint32_t> cnt;
    std::span<const uint8_t>  side;
    std::span<const uint16_t> level;
    std::span<const int64_t>  seq;
};

/// Rows the selection pass marks at a time (#225), which is the most rows a batch holds (OB-12).
constexpr size_t kSelectChunk = kScanBatchRows;
static_assert(kSelectChunk == kTimeRangeRows,
              "a held timestamp column's ranges (#288) are of the rows emit_batches() takes at a time");

/// AND into `mask` whether each of `len` values from `v` is within [lo, hi]: one loop with no branch
/// and no bounds check, which the compiler vectorizes.
template <typename T>
void select_within(const T* v, size_t len, T lo, T hi, uint8_t* mask) {
    for (size_t k = 0; k < len; ++k) {
        mask[k] = static_cast<uint8_t>(mask[k] & static_cast<uint8_t>((v[k] >= lo) & (v[k] <= hi)));
    }
}

/// The rows of one candidate within [start_ns, end_ns] that `filter` keeps, chosen a chunk at a time
/// and handed to `read` one batch a chunk, in the candidate's order (OB-12); false once `read` has
/// said to stop. Every column in `c` is empty or `n` long - a format-2 column cut short is padded
/// before this is called - so the selection runs on whole columns with no branch and no bounds check
/// (#225), filter or none. A row the filter fails is counted into `filtered` and never chosen; when
/// the reader stops at a row, the count is the rows the filter failed before it, as the row-by-row
/// loop this replaced counted them (#47 step 2). The one loop every read emits through - a pooled
/// read, a held one and the unsealed blocks - so none of them can answer differently.
///
/// `ranges`, when given, are the timestamps' least and greatest of each chunk, two a chunk (#288): a chunk
/// none of whose rows can be in [start_ns, end_ns] is passed over without its rows, and counted into
/// `*passed`. Its rows would all have been out of the range, so nothing else changes - not the batches,
/// not `filtered`. Given, they are exactly two a chunk of `n` rows; the caller checks that.
bool emit_batches(size_t n, const RowColumns& c, uint64_t start_ns, uint64_t end_ns,
                  const RowFilter& filter, const BatchReader& read, uint64_t& filtered,
                  std::span<const uint64_t> ranges = {}, uint64_t* passed = nullptr) {
    const bool check = !filter.empty();
    const int64_t  price_lo = filter.price_lo.value_or(std::numeric_limits<int64_t>::min());
    const int64_t  price_hi = filter.price_hi.value_or(std::numeric_limits<int64_t>::max());
    const uint8_t  side_lo  = filter.side_lo.value_or(0);
    const uint8_t  side_hi  = filter.side_hi.value_or(std::numeric_limits<uint8_t>::max());
    const uint16_t level_lo = filter.level_lo.value_or(0);
    const uint16_t level_hi = filter.level_hi.value_or(std::numeric_limits<uint16_t>::max());
    uint8_t  in_range[kSelectChunk];
    uint8_t  keep[kSelectChunk];
    uint32_t chosen[kSelectChunk];
    RowBatch batch{c.ts, c.price, c.qty, c.cnt, c.side, c.level, c.seq, {}};
    for (size_t from = 0; from < n; from += kSelectChunk) {
        const size_t len = std::min(kSelectChunk, n - from);
        if (!ranges.empty()) {
            const size_t z = from / kSelectChunk;
            if (ranges[2 * z + 1] < start_ns || ranges[2 * z] > end_ns) {
                if (passed != nullptr) ++*passed;
                continue;
            }
        }
        const uint64_t* ts = c.ts.data() + from;
        size_t ranged = 0;
        for (size_t k = 0; k < len; ++k) {
            in_range[k] = static_cast<uint8_t>((ts[k] >= start_ns) & (ts[k] <= end_ns));
            ranged += in_range[k];
        }
        if (ranged == 0) continue;
        const uint8_t* mask = in_range;
        if (check) {
            std::memcpy(keep, in_range, len);
            if (filter.has_price()) select_within(c.price.data() + from, len, price_lo, price_hi, keep);
            if (filter.has_side()) select_within(c.side.data() + from, len, side_lo, side_hi, keep);
            if (filter.has_level()) select_within(c.level.data() + from, len, level_lo, level_hi, keep);
            mask = keep;
        }
        // The chosen rows' indices, written whether or not the row is chosen and counted only when
        // it is, so a mask of no pattern costs no mispredicted branch; eight unchosen rows at a time
        // are passed over whole, as a selective condition leaves most of the mask zero.
        size_t kept = 0;
        size_t k = 0;
        for (; k + 8 <= len; k += 8) {
            uint64_t eight = 0;
            std::memcpy(&eight, mask + k, sizeof eight);
            if (eight == 0) continue;
            for (size_t j = k; j < k + 8; ++j) {
                chosen[kept] = static_cast<uint32_t>(from + j);
                kept += mask[j];
            }
        }
        for (; k < len; ++k) {
            chosen[kept] = static_cast<uint32_t>(from + k);
            kept += mask[k];
        }
        if (kept == 0) {
            filtered += ranged;
            continue;
        }
        batch.rows = std::span<const uint32_t>(chosen, kept);
        const BatchVerdict verdict = read(batch);
        if (verdict.stop) {
            // Counted as the row-by-row loop counted them: the rows in the range the filter failed
            // before the one the reader stopped at.
            const size_t at = std::min(verdict.at, kept - 1);
            const size_t last = chosen[at] - from;
            size_t ranged_before = 0;
            for (size_t j = 0; j <= last; ++j) ranged_before += in_range[j];
            filtered += ranged_before - (at + 1);
            return false;
        }
        filtered += ranged - kept;
    }
    return true;
}

/// A reader that hands a batch's rows to `cb` one at a time, built as the row scan always built
/// them (`row_of()`): the row scan, over batches (OB-12). `cb` is held by reference, so the reader
/// lives no longer than the call it is made for.
BatchReader rows_to(const std::function<bool(const SnapshotRow&)>& cb) {
    return [&cb](const RowBatch& b) -> BatchVerdict {
        for (size_t k = 0; k < b.rows.size(); ++k) {
            if (!cb(row_of(b, b.rows[k]))) return {true, k};
        }
        return {};
    };
}

/// A column of a query's read that came back shorter than its segment's rows - a format-2 file cut
/// short - padded with zeros to them, which is what reading it row by row always gave past its end.
/// Said once a read, because a short column is a damaged segment and every query of it pads it.
template <typename T>
void pad_short_column(std::vector<T>& v, bool read, size_t rows, const std::string& dir,
                      const char* file) {
    if (!read || v.size() >= rows) return;
    OB_LOG_WARN("columnar", "segment %s: %s holds %zu of its %zu rows; read as zeros past its end",
                dir.c_str(), file, v.size(), rows);
    v.resize(rows, T{});
}

}  // namespace

ColumnarStore::SegmentRead ColumnarStore::read_segment_rows(
        const SegmentMeta& meta, ColumnSet columns, uint64_t start_ns, uint64_t end_ns,
        const RowFilter& filter, const BatchReader& read, ReadMode mode, uint64_t* filtered,
        bool* stopped) const {
    const bool want_price = columns.has(QueryColumn::Price);
    const bool want_qty   = columns.has(QueryColumn::Quantity);
    const bool want_cnt   = columns.has(QueryColumn::OrderCount);
    const bool want_side  = columns.has(QueryColumn::Side);
    const bool want_level = columns.has(QueryColumn::Level);
    const bool want_seq   = columns.has(QueryColumn::SequenceNumber);

    const std::string& dir = meta.dir_path;

    // A segment written by an older format lacks side, level_index and
    // sequence_number. Reading it anyway would hand back rows with those
    // fields silently zeroed, which is the defect version 2 exists to
    // fix. Refuse it loudly instead - and one of a newer format, which this
    // build cannot decode.
    if (!columnar_format_readable(meta.format_version)) {
        OB_LOG_ERROR("columnar",
                     "Skipping segment %s: unsupported format_version=%u "
                     "(this build reads %u, %u and %u)",
                     dir.c_str(), meta.format_version, kColumnarFormatV2, kColumnarFormatV3, kColumnarFormatV4);
        return SegmentRead::kUnreadable;
    }
    if (columns_in_one_file(meta.format_version) && mode == ReadMode::kQuery && meta.decoded) {
        return read_held_columns(meta, columns, start_ns, end_ns, filter, read, filtered, stopped);
    }

    // A set of buffers from the pool, holding an earlier read's columns. Every column this read uses
    // is read or decoded into its buffer below; one it does not use is emptied here, capacity kept,
    // so that it is empty by construction as a new vector was.
    ReadBuffersLease lease;
    SegmentReadBuffers& b = lease.buffers();
    std::vector<uint64_t>& timestamps = b.timestamps;
    std::vector<uint64_t>& enc_prices = b.enc_prices;
    std::vector<uint64_t>& enc_qtys   = b.enc_qtys;
    std::vector<uint64_t>& enc_seq    = b.enc_seq;
    std::vector<uint32_t>& counts     = b.counts;
    std::vector<uint8_t>&  sides      = b.sides;
    std::vector<uint16_t>& levels     = b.levels;
    if (!columns.has(QueryColumn::TimestampNs)) timestamps.clear();
    if (!want_price) { enc_prices.clear(); b.prices.clear(); }
    if (!want_qty)   { enc_qtys.clear();   b.qtys.clear(); }
    if (!want_cnt)   counts.clear();
    if (!want_side)  sides.clear();
    if (!want_level) levels.clear();
    if (!want_seq)   { enc_seq.clear(); b.zigzag_seq.clear(); b.seqs.clear(); }

    std::vector<int64_t>&  prices = b.prices;
    std::vector<uint64_t>& qtys   = b.qtys;
    std::vector<int64_t>&  seqs   = b.seqs;

    if (columns_in_one_file(meta.format_version)) {
        // One file, the columns the read asks for decoded from it, each block checked against its
        // checksum and holding exactly the segment's rows - so nothing below is short.
        std::string why;
        const ColumnsLoad loaded = load_columns_v3(dir, meta.row_count, columns, b, why);
        if (loaded == ColumnsLoad::kMissing) {
            if (mode == ReadMode::kQuery && !still_indexed(dir)) {
                OB_LOG_DEBUG("columnar", "segment %s was removed while this query read it; "
                                         "its rows are past the retention", dir.c_str());
                return SegmentRead::kRemoved;
            }
            OB_LOG_ERROR("columnar", "Skipping segment %s: missing %s", dir.c_str(), kColumnsV3File);
            return SegmentRead::kUnreadable;
        }
        if (loaded == ColumnsLoad::kBad) {
            OB_LOG_ERROR("columnar", "Skipping segment %s: its %s %s", dir.c_str(), kColumnsV3File,
                         why.c_str());
            return SegmentRead::kUnreadable;
        }
    } else {
        // A missing file is fatal for the segment only when the query needs that column. Before
        // the read set existed every column was needed, so a segment missing any one of the seven
        // was dropped from every query - including queries that would never have looked at it.
        bool missing = false;
        bool removed = false;
        auto need = [&](bool wanted, const char* file, auto& dest) {
            if (!wanted || removed) return;
            if (!read_column_file(dir, file, dest)) {
                // Retention takes a segment out of the index and then deletes its directory
                // without the lock (#165), so a scan that copied it first can find it going.
                // Its rows are past the retention, and leaving them out is the right answer.
                if (mode == ReadMode::kQuery && !still_indexed(dir)) {
                    OB_LOG_DEBUG("columnar", "segment %s was removed while this query read it; "
                                             "its rows are past the retention", dir.c_str());
                    removed = true;
                    return;
                }
                OB_LOG_ERROR("columnar", "Skipping segment %s: missing column %s",
                             dir.c_str(), file);
                missing = true;
            }
        };
        // Every column is opened through the set, the timestamp included - the widening at the
        // top of scan() is what puts it there. A hardcoded `true` here reads as belt and
        // braces and is worse than that: it makes that widening unobservable, so a mutation
        // deleting it survived the test written to catch exactly that.
        need(columns.has(QueryColumn::TimestampNs), "ts.col", timestamps);
        need(want_price, "price.col", enc_prices);
        need(want_qty,   "qty.col",   enc_qtys);
        need(want_cnt,   "cnt.col",   counts);
        need(want_side,  "side.col",  sides);
        need(want_level, "level.col", levels);
        need(want_seq,   "seq.col",   enc_seq);
        if (removed) return SegmentRead::kRemoved;
        if (missing) return SegmentRead::kUnreadable;

        // Decoding follows the set too, and the sequence number is the expensive one: it is
        // Simple8b **and** zigzag-delta, so a query that does not ask for it skips two of the
        // four decode passes a segment would otherwise cost.
        if (want_price) decode_prices_into(enc_prices, prices);
        if (want_qty)   decode_simple8b_into(enc_qtys, meta.row_count, qtys);
        if (want_seq) {
            decode_simple8b_into(enc_seq, meta.row_count, b.zigzag_seq);
            decode_prices_into(b.zigzag_seq, seqs);
        }

        // A short column means a truncated or corrupt segment. Emitting the rows
        // it does have, padded with zeros, is what produced the lost-order-side
        // defect this format version fixes, so refuse the segment instead. Only the columns
        // being read can be short here; one that was never opened is empty by construction.
        const size_t expected = static_cast<size_t>(meta.row_count);
        if ((want_side  && sides.size()  < expected) ||
            (want_level && levels.size() < expected) ||
            (want_seq   && seqs.size()   < expected)) {
            OB_LOG_ERROR("columnar",
                         "Skipping segment %s: short column(s) for row_count=%zu "
                         "(side=%zu level=%zu seq=%zu)",
                         dir.c_str(), expected,
                         sides.size(), levels.size(), seqs.size());
            return SegmentRead::kUnreadable;
        }
        // A merge writes every row it reads into a segment that outlives this one, so it reads a
        // segment whole or not at all (#165 part 2b): the padding below is a query's, and a merged row
        // with a zero timestamp would widen the merged segment's range to the epoch.
        if (mode == ReadMode::kMerge &&
            (timestamps.size() < expected || prices.size() < expected ||
             qtys.size() < expected || counts.size() < expected)) {
            OB_LOG_ERROR("columnar",
                         "segment %s cannot be merged: short column(s) for row_count=%zu "
                         "(ts=%zu price=%zu qty=%zu cnt=%zu)",
                         dir.c_str(), expected, timestamps.size(), prices.size(), qtys.size(),
                         counts.size());
            return SegmentRead::kUnreadable;
        }
        // A query's read pads them instead, so every batch holds whole columns (OB-12).
        pad_short_column(timestamps, columns.has(QueryColumn::TimestampNs), expected, dir, "ts.col");
        pad_short_column(prices, want_price, expected, dir, "price.col");
        pad_short_column(qtys, want_qty, expected, dir, "qty.col");
        pad_short_column(counts, want_cnt, expected, dir, "cnt.col");
    }

    uint64_t failed = 0;
    const bool going = emit_batches(static_cast<size_t>(meta.row_count),
                                    RowColumns{timestamps, prices, qtys, counts, sides, levels, seqs},
                                    start_ns, end_ns, filter, read, failed);
    if (filtered != nullptr) *filtered += failed;
    if (stopped != nullptr) *stopped = !going;
    return SegmentRead::kRead;
}

ColumnarStore::SegmentRead ColumnarStore::read_held_columns(
        const SegmentMeta& meta, ColumnSet columns, uint64_t start_ns, uint64_t end_ns,
        const RowFilter& filter, const BatchReader& read, uint64_t* filtered, bool* stopped) const {
    DecodedColumns& slot = *meta.decoded;
    const std::string& dir = meta.dir_path;

    // What the slot holds of the columns asked for; the rest is read from the file below.
    std::array<DecodedColumns::Column, kColumns> held{};
    ColumnSet missing;
    for (size_t c = 0; c < kColumns; ++c) {
        if (!columns.has(kColumnIds[c])) continue;
        held[c] = slot.get(c);
        if (!held[c]) missing.add(kColumnIds[c]);
    }
    if (missing.count() > 0) {
        // The file as a read without a slot reads it - every check the same - and the missing
        // columns decoded into columns of their own. Nothing is held from a file that fails a check.
        ReadBuffersLease lease;
        std::array<DecodedColumns::Column, kColumns> fresh{};
        std::string why;
        const ColumnsLoad loaded = load_columns_v3(dir, meta.row_count, missing, lease.buffers(), why,
                                                   &fresh, slot.arena());
        if (loaded == ColumnsLoad::kMissing) {
            if (!still_indexed(dir)) {
                OB_LOG_DEBUG("columnar", "segment %s was removed while this query read it; "
                                         "its rows are past the retention", dir.c_str());
                return SegmentRead::kRemoved;
            }
            OB_LOG_ERROR("columnar", "Skipping segment %s: missing %s", dir.c_str(), kColumnsV3File);
            return SegmentRead::kUnreadable;
        }
        if (loaded == ColumnsLoad::kBad) {
            OB_LOG_ERROR("columnar", "Skipping segment %s: its %s %s", dir.c_str(), kColumnsV3File,
                         why.c_str());
            return SegmentRead::kUnreadable;
        }
        if (fresh[0]) {
            OB_LOG_DEBUG("columnar", "segment %s: its timestamps decoded with %zu ranges of %zu rows",
                         dir.c_str(), fresh[0]->time_ranges.size() / 2, kTimeRangeRows);
        }
        for (size_t c = 0; c < kColumns; ++c) {
            if (fresh[c]) held[c] = slot.put(c, std::move(fresh[c]), dir);
        }
    }

    // The timestamps' ranges, which pass over the chunks a narrow range has no row in (#288): two a
    // chunk of the segment's rows, or none - a column decoded before it had ranges - and then every
    // chunk is looked at, as before.
    const auto rows = static_cast<size_t>(meta.row_count);
    std::span<const uint64_t> ranges;
    if (held[0]) {
        const std::vector<uint64_t>& r = held[0]->time_ranges;
        if (r.size() == 2 * ((rows + kSelectChunk - 1) / kSelectChunk)) {
            ranges = r;
        } else if (!r.empty()) {
            OB_LOG_WARN("columnar", "segment %s: %zu timestamp ranges for %zu rows; every chunk is read",
                        dir.c_str(), r.size() / 2, rows);
        }
    }

    // The rows within the range, through the loop read_segment_rows() emits through, from the held
    // columns - each exactly `row_count` long, as a format-3 block decodes or not at all.
    const auto column = [&](size_t c, auto type) {
        using T = decltype(type);
        return held[c] ? held[c]->as<T>() : std::span<const T>{};
    };
    uint64_t failed = 0;
    uint64_t passed = 0;
    const bool going = emit_batches(
        rows,
        RowColumns{column(0, uint64_t{}), column(1, int64_t{}), column(2, uint64_t{}),
                   column(3, uint32_t{}), column(4, uint8_t{}), column(5, uint16_t{}),
                   column(6, int64_t{})},
        start_ns, end_ns, filter, read, failed, ranges, &passed);
    slot.count_passed(passed);
    if (filtered != nullptr) *filtered += failed;
    if (stopped != nullptr) *stopped = !going;
    return SegmentRead::kRead;
}

bool ColumnarStore::read_segment(const SegmentMeta& meta,
                                 const std::function<void(const SnapshotRow&)>& cb) const {
    // Nothing removes a segment a merge is reading - retention and the merge run on one thread -
    // so a missing file here is the corruption it is everywhere else.
    const std::function<bool(const SnapshotRow&)> each = [&](const SnapshotRow& row) {
        cb(row);
        return true;
    };
    return read_segment_rows(meta, ColumnSet::all(), 0, UINT64_MAX, RowFilter{}, rows_to(each),
                             ReadMode::kMerge) == SegmentRead::kRead;
}

ColumnarStore::ScanCost ColumnarStore::scan(uint64_t start_ns, uint64_t end_ns,
                                             std::string_view symbol, std::string_view exchange,
                                             ColumnSet columns,
                                             std::function<void(const SnapshotRow&)> cb) const {
    return scan(start_ns, end_ns, symbol, exchange, columns, RowFilter{},
                [&cb](const SnapshotRow& row) {
                    cb(row);
                    return true;
                });
}

bool ColumnarStore::cannot_hold(const SegmentMeta& meta, const RowFilter& filter, bool* by_price) {
    if (by_price != nullptr) *by_price = false;
    if (filter.has_price() && meta.has_price_range &&
        ((filter.price_lo && meta.max_price < *filter.price_lo) ||
         (filter.price_hi && meta.min_price > *filter.price_hi))) {
        if (by_price != nullptr) *by_price = true;
        return true;
    }
    if ((filter.has_side() || filter.has_level()) && meta.levels != nullptr) {
        // A segment has a set only when every row of it is of a side and below `kLevels`
        // (`LevelSet::from_columns()`), so the rectangle needs no more than that.
        const unsigned side_lo = filter.side_lo.value_or(SIDE_BID);
        const unsigned side_hi = std::min<unsigned>(filter.side_hi.value_or(SIDE_ASK), SIDE_ASK);
        const size_t level_lo = filter.level_lo.value_or(0);
        const size_t level_hi =
            std::min<size_t>(filter.level_hi.value_or(LevelSet::kLevels - 1), LevelSet::kLevels - 1);
        for (unsigned side = side_lo; side <= side_hi; ++side) {
            for (size_t level = level_lo; level <= level_hi; ++level) {
                if (meta.levels->has(static_cast<uint8_t>(side), static_cast<uint16_t>(level))) {
                    return false;
                }
            }
        }
        return true;
    }
    return false;
}

ColumnarStore::ScanCost ColumnarStore::scan(uint64_t start_ns, uint64_t end_ns,
                                             std::string_view symbol, std::string_view exchange,
                                             ColumnSet columns, const RowFilter& filter,
                                             const std::function<bool(const SnapshotRow&)>& cb) const {
    return scan_batches(start_ns, end_ns, symbol, exchange, columns, filter, rows_to(cb));
}

namespace {

/// Whatever the caller asked to be handed, a scan filters on the row's timestamp, so it reads that
/// column. Adding it here rather than trusting the caller means a set built by hand cannot produce
/// a scan that compares every row against a zero it never loaded. The filter's columns likewise
/// (#47 step 2): it is checked on them before a row is chosen.
ColumnSet widened(ColumnSet columns, const RowFilter& filter) {
    columns.add(QueryColumn::TimestampNs);
    if (filter.has_price()) columns.add(QueryColumn::Price);
    if (filter.has_side()) columns.add(QueryColumn::Side);
    if (filter.has_level()) columns.add(QueryColumn::Level);
    return columns;
}

/// The rows no seal has written yet through `read`, block by block in the order they were drained:
/// they are a symbol's newest writes, so a reader that keeps the last row of a tie keeps the one
/// written later (#168). Each block's columns are copied out of its rows into the pool's buffers -
/// only the columns the read asks for, so one it did not ask for is empty here as in a segment's
/// batch - and emitted through the loop a segment's rows are (OB-12). False once the reader stopped.
bool emit_blocks(const std::vector<std::shared_ptr<const RowBlock>>& blocks, ColumnSet columns,
                 uint64_t start_ns, uint64_t end_ns, const RowFilter& filter,
                 const BatchReader& read, uint64_t& filtered) {
    const bool want_price = columns.has(QueryColumn::Price);
    const bool want_qty   = columns.has(QueryColumn::Quantity);
    const bool want_cnt   = columns.has(QueryColumn::OrderCount);
    const bool want_side  = columns.has(QueryColumn::Side);
    const bool want_level = columns.has(QueryColumn::Level);
    const bool want_seq   = columns.has(QueryColumn::SequenceNumber);
    for (const auto& block : blocks) {
        const std::vector<SnapshotRow>& rows = block->rows;
        const size_t n = rows.size();
        if (n == 0) continue;
        ReadBuffersLease lease;
        SegmentReadBuffers& t = lease.buffers();
        const auto copy = [&](bool wanted, auto& dest, auto field) {
            if (!wanted) {
                dest.clear();
                return;
            }
            dest.resize(n);
            for (size_t i = 0; i < n; ++i) dest[i] = field(rows[i]);
        };
        using Row = SnapshotRow;
        copy(true, t.timestamps, [](const Row& r) { return r.timestamp_ns; });
        copy(want_price, t.prices, [](const Row& r) { return r.price; });
        copy(want_qty, t.qtys, [](const Row& r) { return r.quantity; });
        copy(want_cnt, t.counts, [](const Row& r) { return r.order_count; });
        copy(want_side, t.sides, [](const Row& r) { return r.side; });
        copy(want_level, t.levels, [](const Row& r) { return r.level_index; });
        copy(want_seq, t.seqs, [](const Row& r) { return static_cast<int64_t>(r.sequence_number); });
        if (!emit_batches(n, RowColumns{t.timestamps, t.prices, t.qtys, t.counts, t.sides, t.levels,
                                        t.seqs},
                          start_ns, end_ns, filter, read, filtered)) {
            return false;
        }
    }
    return true;
}

}  // namespace

bool ColumnarStore::scan_set(uint64_t start_ns, uint64_t end_ns, std::string_view symbol,
                             std::string_view exchange, ScanSet& set, ScanCost& cost) const {
    // The segments that can hold a row of this range, copied under the shared lock so the files
    // are read without it. Only this symbol's, and only the window each width tier's sorted starts
    // allow (#165): this used to copy every segment of every symbol - three strings each - and
    // filter the copy.
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    // Held until the files are read (#165 part 2b): a merge that replaces a segment this copied
    // removes its files only once every scan that took this generation has let it go.
    set.reading = reader_generation_;
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return false;
    for (const auto& b : it->second.blocks) {
        if (b->min_ts_ns <= end_ns && b->max_ts_ns >= start_ns) set.blocks.push_back(b);
    }
    for (const WidthTier& tier : it->second.tiers) {
        const auto& v = tier.segments;
        const size_t before = set.segments.size();
        const uint64_t from = start_ns > tier.widest_ns ? start_ns - tier.widest_ns : 0;
        auto first = std::lower_bound(
            v.begin(), v.end(), from,
            [](const SegmentMeta& m, uint64_t at) { return m.start_ts_ns < at; });
        for (auto i = first; i != v.end() && i->start_ts_ns <= end_ns; ++i) {
            ++cost.compared;
            if (i->end_ts_ns >= start_ns) set.segments.push_back(*i);
        }
        // Merge time-sorted tiers first. For legacy segments this also supplies the tie-break.
        if (before != 0 && before != set.segments.size()) {
            std::inplace_merge(set.segments.begin(),
                               set.segments.begin() + static_cast<std::ptrdiff_t>(before),
                               set.segments.end(), segment_order_less);
        }
    }
    lock.unlock();
    // A late seal can put its segment ahead of earlier writes (#279). Keep the
    // metadata in place and visit it through the same permutation as the time merge.
    set.order = write_permutation(set.segments);
    return true;
}

ColumnarStore::ScanCost ColumnarStore::scan_batches(uint64_t start_ns, uint64_t end_ns,
                                                     std::string_view symbol,
                                                     std::string_view exchange, ColumnSet columns,
                                                     const RowFilter& filter,
                                                     const BatchReader& read) const {
    columns = widened(columns, filter);
    ScanCost cost;
    ScanSet set;
    if (!scan_set(start_ns, end_ns, symbol, exchange, set, cost)) return cost;
    return read_in_order(set, symbol, exchange, columns, start_ns, end_ns, filter, read, cost);
}

ColumnarStore::ScanCost ColumnarStore::read_in_order(const ScanSet& set, std::string_view symbol,
                                                      std::string_view exchange, ColumnSet columns,
                                                      uint64_t start_ns, uint64_t end_ns,
                                                      const RowFilter& filter,
                                                      const BatchReader& read, ScanCost cost) const {
    cost.candidates = set.segments.size();
    cost.blocks = set.blocks.size();
    OB_LOG_DEBUG("columnar", "scan of %.*s.%.*s [%llu, %llu]: %zu segment(s) compared, %zu read, "
                             "%zu unsealed block(s)",
                 static_cast<int>(symbol.size()), symbol.data(),
                 static_cast<int>(exchange.size()), exchange.data(),
                 static_cast<unsigned long long>(start_ns),
                 static_cast<unsigned long long>(end_ns), cost.compared, cost.candidates,
                 cost.blocks);

    const auto summary = [&]() {
        OB_LOG_DEBUG("columnar", "scan of %.*s.%.*s: %zu segment(s) read, %zu left unread by price "
                                 "and %zu by levels, %llu row(s) filtered before they were built%s",
                     static_cast<int>(symbol.size()), symbol.data(),
                     static_cast<int>(exchange.size()), exchange.data(), cost.segments_read,
                     cost.skipped_by_price, cost.skipped_by_levels,
                     static_cast<unsigned long long>(cost.rows_filtered),
                     cost.stopped ? "; ended by its reader" : "");
    };
    const bool filtering = !filter.empty();
    for (size_t i = 0; i < set.segments.size(); ++i) {
        const auto& meta = set.segments[set.order.empty() ? i : set.order[i]];
        bool by_price = false;
        if (filtering && cannot_hold(meta, filter, &by_price)) {
            ++(by_price ? cost.skipped_by_price : cost.skipped_by_levels);
            continue;
        }
        ++cost.segments_read;
        bool stopped = false;
        read_segment_rows(meta, columns, start_ns, end_ns, filter, read, ReadMode::kQuery,
                          &cost.rows_filtered, &stopped);
        if (stopped) {
            cost.stopped = true;
            summary();
            return cost;
        }
    }
    // Then the rows no seal has written yet, after every segment.
    if (!emit_blocks(set.blocks, columns, start_ns, end_ns, filter, read, cost.rows_filtered)) {
        cost.stopped = true;
    }
    summary();
    return cost;
}

BatchVerdict take_in_steps(ScanPart& part, const RowBatch& batch) {
    // The scan hands a reader no empty batch, so a part sees every batch it is given.
    RowBatch step = batch;
    const size_t n = batch.rows.size();
    for (size_t from = 0; from < n; from += ScanPool::kStepRows) {
        ScanPool::pace();
        step.rows = batch.rows.subspan(from, std::min(ScanPool::kStepRows, n - from));
        if (const BatchVerdict v = part.take(step); v.stop) return {true, from + v.at};
    }
    return {};
}

namespace {

/// The rows a segment may give a range, from its metadata, as if spread evenly over its time - all of
/// them when its range is one instant (#246, #260).
uint64_t segment_rows_in_range(const SegmentMeta& m, uint64_t start_ns, uint64_t end_ns) {
    const uint64_t lo = std::max(m.start_ts_ns, start_ns);
    const uint64_t hi = std::min(m.end_ts_ns, end_ns);
    const uint64_t span = m.end_ts_ns - m.start_ts_ns;
    if (hi < lo) return 0;
    if (span == 0) return m.row_count;
    return static_cast<uint64_t>(static_cast<double>(m.row_count) *
                                 (static_cast<double>(hi - lo) + 1.0) /
                                 (static_cast<double>(span) + 1.0));
}

}  // namespace

uint64_t ColumnarStore::rows_in_range_at_most(uint64_t start_ns, uint64_t end_ns,
                                              std::string_view symbol, std::string_view exchange,
                                              uint64_t enough) const {
    // scan_set()'s walk of the index without its copies, and no further than `enough`: asked before
    // every read a client loop may hand off (#260), most of them small, which pay for this walk.
    uint64_t rows = 0;
    size_t   segments = 0;
    size_t   blocks = 0;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        const auto it = by_symbol_.find(index_key(symbol, exchange));
        if (it == by_symbol_.end()) return 0;
        for (const auto& b : it->second.blocks) {
            if (rows >= enough) break;
            if (b->min_ts_ns <= end_ns && b->max_ts_ns >= start_ns) {
                rows += b->rows.size();
                ++blocks;
            }
        }
        for (const WidthTier& tier : it->second.tiers) {
            const auto& v = tier.segments;
            const uint64_t from = start_ns > tier.widest_ns ? start_ns - tier.widest_ns : 0;
            auto i = std::lower_bound(
                v.begin(), v.end(), from,
                [](const SegmentMeta& m, uint64_t at) { return m.start_ts_ns < at; });
            for (; rows < enough && i != v.end() && i->start_ts_ns <= end_ns; ++i) {
                if (i->end_ts_ns < start_ns) continue;
                rows += segment_rows_in_range(*i, start_ns, end_ns);
                ++segments;
            }
        }
    }
    OB_LOG_DEBUG("columnar", "%.*s.%.*s [%llu, %llu]: at most %llu row(s) in %zu segment(s) and %zu "
                 "block(s)%s", static_cast<int>(symbol.size()), symbol.data(),
                 static_cast<int>(exchange.size()), exchange.data(),
                 static_cast<unsigned long long>(start_ns), static_cast<unsigned long long>(end_ns),
                 static_cast<unsigned long long>(rows), segments, blocks,
                 rows >= enough ? ", counted no further" : "");
    return rows;
}

ColumnarStore::ScanCost ColumnarStore::scan_parts(uint64_t start_ns, uint64_t end_ns,
                                                   std::string_view symbol,
                                                   std::string_view exchange, ColumnSet columns,
                                                   const RowFilter& filter,
                                                   const PartsScan& how) const {
    columns = widened(columns, filter);
    ScanCost cost;
    ScanSet set;
    if (!scan_set(start_ns, end_ns, symbol, exchange, set, cost)) return cost;

    // One part a candidate the filter's proof does not leave unread, and one for the blocks, last.
    // How many the proof left unread before each part is kept, so a scan its reader ends counts
    // them as the scan on one thread would have: the ones before the part it ended at.
    struct Slot {
        const SegmentMeta* meta{nullptr};   // null: the blocks
        uint64_t rows_at_most{0};
        size_t by_price_before{0};
        size_t by_levels_before{0};
        std::unique_ptr<ScanPart> part;
        uint64_t filtered{0};
        bool stopped{false};   // the part's own stop, which ends its candidate and nothing else
        bool on_pool{false};
        bool own{false};          // read on the query's thread straight into the answer (#294)
        uint64_t own_rows{0};     // the rows it put there
        std::shared_ptr<ScanPool::Task> task;
    };
    std::vector<Slot> slots;
    slots.reserve(set.segments.size() + 1);
    size_t by_price = 0;
    size_t by_levels = 0;
    const bool filtering = !filter.empty();
    for (size_t i = 0; i < set.segments.size(); ++i) {
        const auto& meta = set.segments[set.order.empty() ? i : set.order[i]];
        bool price_proof = false;
        if (filtering && cannot_hold(meta, filter, &price_proof)) {
            ++(price_proof ? by_price : by_levels);
            continue;
        }
        Slot s;
        s.meta = &meta;
        s.rows_at_most = meta.row_count;
        s.by_price_before = by_price;
        s.by_levels_before = by_levels;
        slots.push_back(std::move(s));
    }
    const size_t segment_slots = slots.size();
    // The rows each candidate may give this range, read from its metadata as if spread evenly over
    // its time - all of it when its range is one instant.
    uint64_t in_range = 0;
    uint64_t largest = 0;
    for (Slot& s : slots) {
        const uint64_t rows = segment_rows_in_range(*s.meta, start_ns, end_ns);
        in_range += rows;
        largest = std::max(largest, rows);
    }
    // Divided only where a pool can speed it up. Nothing to divide - no pool, no threads, one
    // candidate - or a LIMIT the first candidate's rows may meet on their own, as a small one does;
    // and, measured on the x86 host, a scan of a few thousand rows paid a few microseconds for the
    // queue and won nothing, and one whose rows are mostly in one candidate paid the copy of its
    // part on top of reading it. Below those, one thread's scan - the scan_batches() this replaces
    // when it can - with no queue to pass through. Nor while every CPU has a client loop serving on
    // it (`cpu_to_spare()`, #249): the pool's threads would wait behind the loops, and the scan with
    // them.
    const bool worth = how.divide_small ||
                       (in_range >= kScanDivideMinRows && largest <= in_range / 4 * 3);
    const bool divide = how.pool != nullptr && how.pool->threads() > 0 && segment_slots > 1 &&
                        (how.limit_rows == UINT64_MAX || how.limit_rows > slots[0].rows_at_most) &&
                        worth;
    if (!divide || !how.pool->cpu_to_spare() || !how.pool->claim()) {
        return read_in_order(set, symbol, exchange, columns, start_ns, end_ns, filter, how.direct,
                             cost);
    }
    ScanPool* const pool = how.pool;
    struct Release {
        ScanPool* pool;
        ~Release() { pool->release(); }
    } const released{pool};
    if (!set.blocks.empty()) {
        Slot s;
        for (const auto& b : set.blocks) s.rows_at_most += b->rows.size();
        s.by_price_before = by_price;
        s.by_levels_before = by_levels;
        slots.push_back(std::move(s));
    }
    cost.candidates = set.segments.size();
    cost.blocks = set.blocks.size();

    // A part read wherever it is taken. Its reader checks `stop` between batches, so a part the
    // answer no longer needs - a LIMIT reached, a refusal, a throw - ends at its next batch.
    const std::thread::id here = std::this_thread::get_id();
    std::atomic<bool> stop{false};
    const auto read_slot = [&](Slot& s) {
        s.on_pool = std::this_thread::get_id() != here;
        BatchReader into;
        if (!s.on_pool && how.own_direct) {
            // The query's own thread reads a candidate only when it is the one the fold needs next -
            // its turn in run_or_wait(), or one the LIMIT kept from the pool - so a row answer's rows
            // go straight into it through `direct`, as an undivided scan's do (#294), rather than into
            // a part of their own: new memory every read, then copied onto the answer. `direct` counts
            // the LIMIT and stops at the answer's ceiling, the fold's work for a part.
            s.own = true;
            into = [&s, &how](const RowBatch& b) -> BatchVerdict {
                const BatchVerdict v = how.direct(b);
                s.own_rows += v.stop ? std::min(b.rows.size(), v.at + 1) : b.rows.size();
                return v;
            };
        } else {
            s.part = how.make_part();
            into = [&s, &stop](const RowBatch& b) -> BatchVerdict {
                if (stop.load(std::memory_order_relaxed)) return {true, 0};
                // On a pool thread a step at a time, so a client loop woken onto the thread's CPU
                // waits about a microsecond rather than a batch - or the scheduler's tick, on a
                // kernel that preempts lazily (#248).
                return s.on_pool ? take_in_steps(*s.part, b) : s.part->take(b);
            };
        }
        if (s.meta != nullptr) {
            read_segment_rows(*s.meta, columns, start_ns, end_ns, filter, into, ReadMode::kQuery,
                              &s.filtered, &s.stopped);
        } else {
            s.stopped = !emit_blocks(set.blocks, columns, start_ns, end_ns, filter, into, s.filtered);
        }
    };

    // Handed out ahead of the fold by at most the pool's threads and one - so as many parts are
    // held as can be read at once - and, under a LIMIT, only while what has been folded and what
    // is out may still fall short of it; under the answer's ceiling (#257), only while what is out
    // may still fit in it.
    const size_t n = slots.size();
    const size_t window = static_cast<size_t>(pool->threads()) + 1;
    size_t handed = 0;
    uint64_t folded_rows = 0;
    uint64_t out_rows = 0;
    const auto hand_out = [&](size_t folding) {
        while (handed < n && handed < folding + window &&
               (how.limit_rows == UINT64_MAX || folded_rows + out_rows < how.limit_rows) &&
               (!how.rows_room || out_rows < how.rows_room())) {
            Slot& s = slots[handed];
            out_rows += s.rows_at_most;
            s.task = pool->submit([&read_slot, &s] { read_slot(s); });
            ++handed;
        }
    };
    // Every part handed out after `from` finished or dropped - before anything this frame owns, the
    // slots and `stop` among them, goes.
    const auto settle = [&](size_t from) {
        stop.store(true, std::memory_order_relaxed);
        for (size_t j = from; j < handed; ++j) {
            if (slots[j].task) pool->drop_or_wait(*slots[j].task);
        }
    };

    size_t k = 0;
    bool ended = false;
    std::chrono::steady_clock::duration waited{};
    try {
        for (; k < n; ++k) {
            hand_out(k);
            Slot& s = slots[k];
            if (s.task) {
                // Waited for, not helped with: a query that read another of its parts while the
                // one it needs was read elsewhere was measured slower, because what it read held
                // up the fold, and with it the parts handed out to the threads that had finished.
                const auto t0 = std::chrono::steady_clock::now();
                pool->run_or_wait(*s.task);
                waited += std::chrono::steady_clock::now() - t0;
                out_rows -= s.rows_at_most;
            } else {
                // Past what the LIMIT lets out ahead: read here, when it is the one the fold needs.
                pool->ran_here();
                read_slot(s);
            }
            if (s.meta != nullptr) ++cost.segments_read;
            cost.rows_filtered += s.filtered;
            // Whether the scan goes on is the fold's to say: a part that stops ends its own
            // candidate - at the rows its answer can use, or at a refusal its fold then makes. A
            // candidate read straight into the answer (#294) has had its fold: `direct` stopped it at
            // the LIMIT or the ceiling, which ends the scan, or took all its rows.
            bool more = false;
            if (s.own) {
                more = !s.stopped;
                folded_rows += s.own_rows;
            } else {
                more = how.fold(*s.part);
                folded_rows += s.part->rows();
                s.part.reset();   // its memory, now
            }
            if (!more) {
                ended = true;
                break;
            }
        }
    } catch (...) {
        settle(k + 1);
        throw;
    }
    settle(ended ? k + 1 : n);

    cost.stopped = ended;
    if (ended) {
        cost.skipped_by_price = slots[k].by_price_before;
        cost.skipped_by_levels = slots[k].by_levels_before;
    } else {
        cost.skipped_by_price = by_price;
        cost.skipped_by_levels = by_levels;
    }
    size_t pooled = 0;
    size_t own = 0;
    for (size_t j = 0; j < std::min(n, ended ? k + 1 : n); ++j) {
        pooled += slots[j].on_pool ? 1 : 0;
        own += slots[j].own ? 1 : 0;
    }
    OB_LOG_DEBUG("columnar", "scan of %.*s.%.*s [%llu, %llu]: %zu part(s), %zu on the pool and %zu read "
                             "straight into the answer, waited %.3f ms for parts; %zu segment(s) read, "
                             "%zu left unread by price and %zu by levels, %llu row(s) filtered%s",
                 static_cast<int>(symbol.size()), symbol.data(),
                 static_cast<int>(exchange.size()), exchange.data(),
                 static_cast<unsigned long long>(start_ns), static_cast<unsigned long long>(end_ns),
                 ended ? k + 1 : n, pooled, own,
                 std::chrono::duration<double, std::milli>(waited).count(), cost.segments_read,
                 cost.skipped_by_price, cost.skipped_by_levels,
                 static_cast<unsigned long long>(cost.rows_filtered),
                 ended ? "; ended by its reader" : "");
    return cost;
}

ColumnarStore::PricedBook ColumnarStore::book_at_by_price(uint64_t at, std::string_view symbol,
                                                         std::string_view exchange,
                                                         size_t depth) const {
    return compose_by_price(at, symbol, exchange, depth, nullptr);
}

namespace {

/// The instant after `t` - the first a composition from a summary as of `t` reads rows at (#272) - or
/// `t` itself at the clock's end, where there is none after.
uint64_t after_instant(uint64_t t) {
    return t == UINT64_MAX ? t : t + 1;
}

}  // namespace

namespace {

/// The composition by price that compose_by_price() and compose_from_seal() share (#286): the two sides, the last
/// row applied and the best track's instants. Rows go in from a summary's book, a batch at a time as a decoder
/// gives them (#266, #271), or a row at a time as a merge delivers them (#233, #243). One class, so that a
/// summary composed from a seal's own columns and one composed from the segment's file cannot differ.
class PriceComposer {
public:
    PriceComposer(ColumnarStore::PricedBook& out, BestTrack* track) : out_(out), track_(track) {}

    /// The book the composition starts from - `summary`'s, or none - and the track's first entry at `from`, the
    /// summary's time. Again, from nothing, when a read gives up on the order it hoped for.
    void start(const BookSummary* summary, uint64_t from) {
        bids_.clear();
        asks_.clear();
        out_.as_of.reset();
        out_.from_summary.reset();
        if (summary != nullptr) {
            for (const SnapshotRow& r : summary->rows) apply(r);
            SnapshotRow label{};
            label.timestamp_ns    = summary->header.as_of_ts;
            label.sequence_number = summary->header.as_of_seq;
            out_.as_of = label;
            out_.from_summary = summary->header.as_of_ts;
        }
        instant_  = 0;
        pending_  = false;
        last_     = 0;
        in_order_ = true;
        kept_     = 0;
        if (track_ != nullptr) {
            track_->header.from_ts = from;
            track_->header.from_first_row = !out_.from_summary.has_value();
            track_->entries.assign(1, BestTrackEntry{from, top_now()});
        }
    }

    /// A batch's rows as a decoder gives them, each at or after the one before it in time. At a row before
    /// it, the rows ahead of that one applied, in_order() false, and the verdict to stop there.
    BatchVerdict apply_batch(const RowBatch& b) {
        for (size_t k = 0; k < b.rows.size(); ++k) {
            const uint32_t i = b.rows[k];
            const uint64_t ts = b.ts[i];
            if (ts < last_) {
                in_order_ = false;
                return {true, k};
            }
            last_ = ts;
            ++kept_;
            note_instant(ts);
            apply_at(b, i);
        }
        // The row the book is as of: the last applied, once a batch rather than once a row.
        if (!b.rows.empty()) fill_row(out_.as_of.emplace(), b, b.rows.back());
        return {};
    }

    /// One row as the merge delivers it.
    bool apply_row(const SnapshotRow& r) {
        note_instant(r.timestamp_ns);
        return apply(r);
    }

    /// One row of a run that has to come in time order, as a decoder gives a segment's (#286): false - and
    /// in_order() false, the row not applied - when it is before the one ahead of it.
    bool apply_row_in_order(const SnapshotRow& r) {
        if (r.timestamp_ns < last_) {
            in_order_ = false;
            return false;
        }
        last_ = r.timestamp_ns;
        ++kept_;
        note_instant(r.timestamp_ns);
        return apply(r);
    }

    bool in_order() const { return in_order_; }
    uint64_t kept() const { return kept_; }

    /// The track's last instant closed, and the best `depth` prices of each side put in the book.
    void finish(size_t depth) {
        if (track_ != nullptr) {
            if (pending_) close_instant();
            track_->header.entries = static_cast<uint32_t>(track_->entries.size());
        }
        out_.bid_prices = bids_.size();
        out_.ask_prices = asks_.size();
        take(bids_, depth);
        take(asks_, depth);
    }

private:
    bool apply(const SnapshotRow& r) {
        out_.as_of = r;
        if (r.side == SIDE_BID) {
            if (r.quantity == 0) {
                bids_.remove(r.price);
            } else {
                bids_.put(r);
            }
        } else if (r.side == SIDE_ASK) {
            if (r.quantity == 0) {
                asks_.remove(r.price);
            } else {
                asks_.put(r);
            }
        }
        return true;
    }

    // The best of each side where the composition starts, and after each instant at which it changed: the
    // rows of one instant are applied together, and the best after all of them is the one in force, as a
    // series takes it (#243).
    BookTop top_now() {
        BookTop t;
        if (!bids_.empty()) {
            t.has_bid = true;
            t.bid = bids_.best();
        }
        if (!asks_.empty()) {
            t.has_ask = true;
            t.ask = asks_.best();
        }
        return t;
    }

    void close_instant() {
        if (const BookTop t = top_now(); !(t == track_->entries.back().top)) {
            track_->entries.push_back(BestTrackEntry{instant_, t});
        }
    }

    // The track's part of a row at `ts`: the instant before it closes when this one is another.
    void note_instant(uint64_t ts) {
        if (track_ != nullptr) {
            if (pending_ && ts != instant_) close_instant();
            instant_ = ts;
            pending_ = true;
        }
    }

    // apply(), for row `i` of a batch as the decoder gives it (#271): its side, quantity and price read from
    // the columns as row_of() reads them, and a row kept written into its side's slot field by field. A row
    // built on the stack and copied - into `out.as_of`, then into the side - was read back by wide loads of
    // what narrow stores had just written, and applying a row waited on that.
    void apply_at(const RowBatch& b, uint32_t i) {
        const uint8_t  side  = b.side.empty() ? uint8_t{0} : b.side[i];
        const uint64_t qty   = b.qty.empty() ? uint64_t{0} : b.qty[i];
        const int64_t  price = b.price.empty() ? int64_t{0} : b.price[i];
        if (side == SIDE_BID) {
            if (qty == 0) {
                bids_.remove(price);
            } else {
                fill_row(bids_.place(price), b, i);
            }
        } else if (side == SIDE_ASK) {
            if (qty == 0) {
                asks_.remove(price);
            } else {
                fill_row(asks_.place(price), b, i);
            }
        }
    }

    template <typename Side>
    void take(const Side& side, size_t depth) {
        size_t level = 0;
        for (const SnapshotRow& row : side.best_first()) {
            if (level >= depth) break;
            SnapshotRow r = row;
            // A position past what the field holds only in a read of more than 65535 prices a side, which
            // nothing answers: the live book holds 1000.
            r.level_index = static_cast<uint16_t>(std::min<size_t>(level, UINT16_MAX));
            ++level;
            out_.rows.push_back(r);
        }
    }

    ColumnarStore::PricedBook& out_;
    BestTrack* track_;
    // The row holding each price, by side: a table from price to row and the best price at hand, sorted once
    // at the end (#266). A std::map here was half of what composing a summary cost.
    PriceSide<true>  bids_;
    PriceSide<false> asks_;
    uint64_t instant_{0};
    bool     pending_{false};
    uint64_t last_{0};
    bool     in_order_{true};
    uint64_t kept_{0};
};

}  // namespace

ColumnarStore::PricedBook ColumnarStore::compose_by_price(uint64_t at, std::string_view symbol,
                                                         std::string_view exchange, size_t depth,
                                                         BestTrack* track) const {
    PricedBook out;
    PriceComposer c(out, track);
    ColumnSet columns;
    columns.add(QueryColumn::TimestampNs);
    columns.add(QueryColumn::SequenceNumber);
    columns.add(QueryColumn::Side);
    columns.add(QueryColumn::Price);
    columns.add(QueryColumn::Quantity);
    columns.add(QueryColumn::OrderCount);

    // The newest summary as of at most `at` and the candidates of the rows after it, under one lock:
    // a summary that a row published after the gather falsifies is out of the index by then, and the
    // candidates gathered with it are the ones it was true of.
    Gathered g;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        gather_locked(0, at, symbol, exchange, at, g);
    }
    uint64_t from = 0;        // the summary's time, where the track starts
    uint64_t rows_from = 0;   // the first time of a row applied to it: the instant after (#272)
    BookSummary summary;
    bool from_summary = false;
    if (g.summary.has_value()) {
        if (read_book_summary(g.summary->second, summary).empty()) {
            from_summary = true;
            from = summary.header.as_of_ts;
            rows_from = after_instant(from);
        } else {
            // read_book_summary() said why. The rows themselves are the answer, from the first.
            g = Gathered{};
            std::shared_lock<std::shared_mutex> lock(index_mtx_);
            gather_locked(0, at, symbol, exchange, std::nullopt, g);
        }
    }
    // The book the composition starts from - the summary's, or none - and the track's first entry.
    c.start(from_summary ? &summary : nullptr, from);

    // A summary's span is mostly the segment sealed since the summary it starts from, and the row at
    // the summary's time that ends the segment before it: segments whose rows come in time order one
    // after another, and no block with a row in the span. Then the rows are applied as the decoder
    // gives them, a batch at a time and the segments in the order the merge ranks them, rather than
    // copied into runs, sorted if they need it and merged (#266). The merge hands over the earliest
    // time first and, at one time, the lower rank: the same rows in the same order, as long as no row
    // comes before the one ahead of it. One that does - an event time a client gave - sends the
    // composition back to the merge, from the start.
    const auto reaches = [&](const std::shared_ptr<const RowBlock>& b) {
        return !(b->max_ts_ns < rows_from || b->min_ts_ns > at);
    };
    const bool in_sequence =
        g.found && !g.segments.empty() &&
        std::is_sorted(g.segments.begin(), g.segments.end(), [](const SegmentMeta& a, const SegmentMeta& b) {
            return a.write_order < b.write_order;
        }) &&
        std::all_of(g.segments.begin(), g.segments.end(),
                    [](const SegmentMeta& m) { return m.time_range_is_rows; }) &&
        std::none_of(g.blocks.begin(), g.blocks.end(), reaches);
    bool direct = false;
    if (in_sequence) {
        uint64_t filtered = 0;
        const BatchReader as_read = [&](const RowBatch& b) -> BatchVerdict { return c.apply_batch(b); };
        for (const SegmentMeta& m : g.segments) {
            read_segment_rows(m, columns, rows_from, at, RowFilter{}, as_read, ReadMode::kQuery, &filtered);
            if (!c.in_order()) break;
        }
        if (c.in_order()) {
            direct = true;
            out.cost.candidates    = g.segments.size();
            out.cost.blocks        = g.blocks.size();
            out.cost.kept          = c.kept();
            out.cost.delivered     = c.kept();
            out.cost.rows_filtered = filtered;
        } else {
            OB_LOG_DEBUG("columnar", "book by price of %.*s.%.*s at %llu: its segments' rows are not in "
                                     "time order; composed again through the merge",
                         static_cast<int>(symbol.size()), symbol.data(),
                         static_cast<int>(exchange.size()), exchange.data(),
                         static_cast<unsigned long long>(at));
            c.start(from_summary ? &summary : nullptr, from);
        }
    }
    if (!direct) {
        out.cost = scan_gathered(g, rows_from, at, symbol, exchange, columns, RowFilter{},
                                 [&](const SnapshotRow& r) { return c.apply_row(r); });
    }
    c.finish(depth);
    OB_LOG_DEBUG("columnar", "book by price of %.*s.%.*s at %llu: %zu bid and %zu ask price(s), %zu "
                             "answered; from %s, then %llu row(s) read from %zu candidate(s), %s",
                 static_cast<int>(symbol.size()), symbol.data(),
                 static_cast<int>(exchange.size()), exchange.data(),
                 static_cast<unsigned long long>(at), out.bid_prices, out.ask_prices,
                 out.rows.size(),
                 out.from_summary ? ("the summary as of " + std::to_string(*out.from_summary)).c_str()
                                  : "the first row",
                 static_cast<unsigned long long>(out.cost.kept), out.cost.candidates,
                 direct ? "in sequence as decoded" : "merged by time");
    return out;
}

std::optional<ColumnarStore::PricedBook> ColumnarStore::compose_from_sealed_rows(
        uint64_t as_of, std::string_view symbol, std::string_view exchange, const std::string& dir,
        std::span<const std::shared_ptr<const RowBlock>> sealed, BestTrack& track, std::string& why) const {
    // What compose_by_price(as_of) would gather, under the same lock: the newest summary, and after it the one
    // segment the seal wrote, from the rows these blocks hold - and nothing else.
    Gathered g;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        gather_locked(0, as_of, symbol, exchange, as_of, g);
    }
    if (!g.found || !g.summary.has_value()) {
        why = "no summary to start from";
        return std::nullopt;
    }
    if (g.segments.size() != 1 || g.segments.front().dir_path != dir || !g.segments.front().time_range_is_rows) {
        why = "the index holds other rows after the summary";
        return std::nullopt;
    }
    if (!g.blocks.empty()) {
        why = "a published block has rows after the summary";
        return std::nullopt;
    }
    BookSummary base;
    if (!read_book_summary(g.summary->second, base).empty()) {
        why = "the summary does not read back";
        return std::nullopt;
    }
    PricedBook book;
    BestTrack composed;
    PriceComposer c(book, &composed);
    const uint64_t from = base.header.as_of_ts;
    c.start(&base, from);
    // The segment's rows are the blocks' rows, block after block, in the order the seal appended them; from
    // the instant after the summary's time (#272) to the summary's own, as a read of the segment takes them.
    const uint64_t rows_from = after_instant(from);
    uint64_t filtered = 0;
    for (const auto& b : sealed) {
        for (const SnapshotRow& r : b->rows) {
            if (r.timestamp_ns < rows_from || r.timestamp_ns > as_of) {
                ++filtered;
                continue;
            }
            if (!c.apply_row_in_order(r)) {
                why = "its segment's rows go back in time";
                return std::nullopt;
            }
        }
    }
    book.cost.candidates    = 1;
    book.cost.kept          = c.kept();
    book.cost.delivered     = c.kept();
    book.cost.rows_filtered = filtered;
    c.finish(SIZE_MAX);
    track = std::move(composed);
    return book;
}

namespace {

/// `bytes` at `path` through a temporary and a rename, with no sync of its own: a book summary (#233)
/// and its best track (#243), which nothing has to find after a power cut. One that does not read
/// back - empty, cut short or garbage - fails its checks and is not used: a read composes the book
/// from the rows instead, and a series reads them. 0, or the errno, and then no file is left.
int write_unsynced(const std::string& path, std::string_view bytes) {
    const std::string tmp = path + ".tmp";
    // OB_DURABLE: nothing - a summary or a track that does not read back is not used
    // (book_summary.hpp, best_track.hpp), and the WAL holds every row a summary does: a seal takes
    // only rows whose records a sync has already put on the device (#247).
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0640);
    if (fd < 0) return errno;
    const char* p = bytes.data();
    size_t left = bytes.size();
    int err = 0;
    while (left > 0 && err == 0) {
        const ssize_t n = ::write(fd, p, left);
        if (n < 0) {
            if (errno != EINTR) err = errno;
            continue;
        }
        p += n;
        left -= static_cast<size_t>(n);
    }
    if (::close(fd) != 0 && err == 0) err = errno;
    if (err == 0 && ::rename(tmp.c_str(), path.c_str()) != 0) err = errno;
    if (err != 0) ::unlink(tmp.c_str());
    return err;
}

}  // namespace

ColumnarStore::SummaryWrite ColumnarStore::write_book_summary(
        std::string_view symbol, std::string_view exchange, const std::string& dir,
        std::span<const std::shared_ptr<const RowBlock>> sealed) {
    SummaryWrite out;
    // As of the latest time a segment of the symbol holds a row at: a block's rows are the next
    // seal's, and a summary that waited for them would falsify itself on the next restart, when the
    // WAL brings them back as a publish.
    uint64_t as_of = 0;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        const auto it = by_symbol_.find(index_key(symbol, exchange));
        bool any = false;
        if (it != by_symbol_.end()) {
            for (const WidthTier& tier : it->second.tiers) {
                for (const SegmentMeta& m : tier.segments) {
                    as_of = std::max(as_of, m.end_ts_ns);
                    any = true;
                }
            }
        }
        if (!any) {
            out.why_not = "no segment of the symbol is indexed";
            return out;
        }
        SymbolIndex& si = it->second;
        if (!si.summaries.empty() && si.summaries.rbegin()->first >= as_of) {
            out.why_not = "a summary as of that time is there";
            return out;
        }
        si.pending_summary = as_of;
        si.pending_falsified = false;
    }
    out.as_of_ts = as_of;
    // The best of each side through the same composition, for the track beside the summary (#243).
    BestTrack track;
    PricedBook book;
    // From the rows of the blocks the seal wrote, when they are all the rows after the newest summary (#286):
    // the same rows in the same order as a read of the segment would give, without reading it back.
    if (!sealed.empty()) {
        std::string why;
        if (auto composed = compose_from_sealed_rows(as_of, symbol, exchange, dir, sealed, track, why)) {
            book = std::move(*composed);
            out.from_sealed_rows = true;
        } else {
            out.sealed_rows_why_not = why;
            OB_LOG_DEBUG("columnar", "book summary of %.*s.%.*s as of %llu not composed from the rows its seal "
                                     "wrote: %s",
                         static_cast<int>(symbol.size()), symbol.data(),
                         static_cast<int>(exchange.size()), exchange.data(),
                         static_cast<unsigned long long>(as_of), why.c_str());
        }
    }
    if (!out.from_sealed_rows) book = compose_by_price(as_of, symbol, exchange, SIZE_MAX, &track);
    track.header.as_of_ts = as_of;
    out.rows_read = book.cost.kept;
    out.prices = book.rows.size();
    BookSummary summary;
    summary.header.as_of_ts  = as_of;
    summary.header.as_of_seq = book.as_of ? book.as_of->sequence_number : 0;
    summary.header.rows      = static_cast<uint32_t>(book.rows.size());
    summary.rows             = book.rows;
    const std::string bytes = encode_book_summary(summary);
    const std::string path = (fs::path(dir) / book_summary_file(as_of)).string();
    // Neither is synced (#247). A summary falls due at nearly every seal of a busy symbol, and synced
    // - the file, then its directory - it cost a writer on a capped device a journal force a tick and
    // 2.7% of its levels a second. One that a power cut loses or cuts short is not used, and the read
    // composes the book from further back. The track first, and kept only beside a summary that was
    // written, since a series that leaves a track for the rows after it starts them from that
    // summary's book.
    const std::string track_bytes = encode_best_track(track);
    const std::string track_path = (fs::path(dir) / best_track_file(as_of)).string();
    const int track_err = write_unsynced(track_path, track_bytes);
    const int err = write_unsynced(path, bytes);
    if (err != 0 && track_err == 0) {
        std::error_code ec;
        fs::remove(track_path, ec);
    }

    std::unique_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    const bool falsified = it == by_symbol_.end() || it->second.pending_falsified;
    if (it != by_symbol_.end()) {
        it->second.pending_summary.reset();
        it->second.pending_falsified = false;
    }
    if (err != 0) {
        out.why_not = std::string("cannot write ") + path + ": " + std::strerror(err);
        return out;
    }
    if (falsified || indexed_dirs_.count(dir) == 0) {
        lock.unlock();
        std::error_code ec;
        fs::remove(path, ec);
        if (track_err == 0) fs::remove(track_path, ec);
        out.why_not = falsified ? "a row at or before its time was published while it was written"
                                : "its segment left the index while it was written";
        return out;
    }
    it->second.summaries[as_of] = path;
    if (track_err == 0) {
        it->second.tracks[as_of] = SymbolIndex::TrackRef{track.header.from_ts, track_path};
        out.track_entries = track.entries.size();
        out.track_bytes = track_bytes.size();
    } else {
        out.track_why_not = "cannot write " + track_path + ": " + std::strerror(track_err);
    }
    lock.unlock();
    out.written = true;
    out.bytes = bytes.size();
    if (track_err == 0) {
        OB_LOG_DEBUG("columnar", "best track of %.*s.%.*s as of %llu: %zu entr%s from %llu, %zu bytes",
                     static_cast<int>(symbol.size()), symbol.data(),
                     static_cast<int>(exchange.size()), exchange.data(),
                     static_cast<unsigned long long>(as_of), out.track_entries,
                     out.track_entries == 1 ? "y" : "ies",
                     static_cast<unsigned long long>(track.header.from_ts), out.track_bytes);
    } else {
        OB_LOG_WARN("columnar", "best track of %.*s.%.*s as of %llu not written: %s - a series reads "
                                "its rows",
                    static_cast<int>(symbol.size()), symbol.data(),
                    static_cast<int>(exchange.size()), exchange.data(),
                    static_cast<unsigned long long>(as_of), out.track_why_not.c_str());
    }
    return out;
}

std::vector<uint64_t> ColumnarStore::book_summaries(std::string_view symbol,
                                                    std::string_view exchange) const {
    std::vector<uint64_t> out;
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return out;
    for (const auto& [as_of, path] : it->second.summaries) out.push_back(as_of);
    return out;
}

std::vector<uint64_t> ColumnarStore::best_tracks(std::string_view symbol,
                                                 std::string_view exchange) const {
    std::vector<uint64_t> out;
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return out;
    for (const auto& [as_of, track] : it->second.tracks) out.push_back(as_of);
    return out;
}

void ColumnarStore::falsify_summaries_locked(SymbolIndex& si, uint64_t ts,
                                             std::vector<std::string>& files) {
    if (si.pending_summary.has_value() && ts <= *si.pending_summary) si.pending_falsified = true;
    for (auto it = si.summaries.lower_bound(ts); it != si.summaries.end();) {
        files.push_back(it->second);
        it = si.summaries.erase(it);
    }
    // A track ending at or after the row's time was composed without it (#243), as its summary was.
    for (auto it = si.tracks.lower_bound(ts); it != si.tracks.end();) {
        files.push_back(it->second.path);
        it = si.tracks.erase(it);
    }
}

void ColumnarStore::remove_summary_files(const std::vector<std::string>& files, std::string_view why) {
    std::unordered_set<std::string> dirs;
    for (const std::string& f : files) {
        std::error_code ec;
        fs::remove(f, ec);
        dirs.insert(fs::path(f).parent_path().string());
        OB_LOG_DEBUG("columnar", "%s %s removed: %.*s%s",
                     is_best_track_file(fs::path(f).filename().string()) ? "best track" : "book summary",
                     f.c_str(), static_cast<int>(why.size()), why.data(),
                     ec ? " (and it could not be)" : "");
    }
    for (const std::string& d : dirs) {
        if (const int err = sync_directory(d); err != 0 && err != ENOENT) {
            OB_LOG_WARN("columnar", "book summaries or best tracks removed from %s, and the "
                                    "directory cannot be synced (%s): a power cut could bring them "
                                    "back",
                        d.c_str(), std::strerror(err));
        }
    }
}

void ColumnarStore::report_falsified(const std::vector<std::string>& files, std::string_view why) {
    size_t tracks = 0;
    for (const std::string& f : files) {
        if (is_best_track_file(fs::path(f).filename().string())) ++tracks;
    }
    OB_LOG_INFO("columnar", "%zu book summar%s and %zu best track(s) removed: %.*s",
                files.size() - tracks, files.size() - tracks == 1 ? "y" : "ies", tracks,
                static_cast<int>(why.size()), why.data());
    remove_summary_files(files, why);
}

bool ColumnarStore::overlaps_later_range_locked(const SymbolIndex& si, const SegmentMeta& added) {
    for (const WidthTier& tier : si.tiers) {
        // The next segment in this tier's time index: of those, the one that starts first, so
        // the only one to look at - if it starts after `added` ends, so do the rest.
        const auto& v = tier.segments;
        const auto after = std::upper_bound(v.begin(), v.end(), added, segment_order_less);
        if (after == v.end() || after->start_ts_ns > added.end_ts_ns) continue;
        OB_LOG_DEBUG("columnar", "segment %s of %s.%s, [%llu, %llu], overlaps %s "
                                 "in the time index",
                     added.dir_path.c_str(), added.symbol.c_str(), added.exchange.c_str(),
                     static_cast<unsigned long long>(added.start_ts_ns),
                     static_cast<unsigned long long>(added.end_ts_ns), after->dir_path.c_str());
        return true;
    }
    return false;
}

void ColumnarStore::drop_summaries_in_locked(SymbolIndex& si, const std::string& dir) {
    const fs::path in(dir);
    for (auto s = si.summaries.begin(); s != si.summaries.end();) {
        s = fs::path(s->second).parent_path() == in ? si.summaries.erase(s) : std::next(s);
    }
    for (auto t = si.tracks.begin(); t != si.tracks.end();) {
        t = fs::path(t->second.path).parent_path() == in ? si.tracks.erase(t) : std::next(t);
    }
}

void ColumnarStore::register_summaries_locked(const SegmentMeta& meta) {
    std::error_code ec;
    for (const auto& entry : fs::directory_iterator(meta.dir_path, ec)) {
        const std::string name = entry.path().filename().string();
        if (is_best_track_file(name)) {
            BestTrackHeader header;
            if (const std::string err = read_best_track_header(entry.path().string(), header);
                !err.empty()) {
                OB_LOG_WARN("columnar", "best track %s not used: %s - a series reads the rows",
                            entry.path().c_str(), err.c_str());
                continue;
            }
            by_symbol_[index_key(meta.symbol, meta.exchange)].tracks[header.as_of_ts] =
                SymbolIndex::TrackRef{header.from_ts, entry.path().string()};
            continue;
        }
        if (!is_book_summary_file(name)) continue;
        BookSummaryHeader header;
        // The whole file, not its header alone (#247): a summary is written with no sync of its own.
        if (const std::string err = check_book_summary(entry.path().string(), header);
            !err.empty()) {
            OB_LOG_WARN("columnar", "book summary %s not used: %s", entry.path().c_str(), err.c_str());
            continue;
        }
        by_symbol_[index_key(meta.symbol, meta.exchange)].summaries[header.as_of_ts] =
            entry.path().string();
    }
}

std::vector<std::pair<std::string, std::string>> ColumnarStore::symbols() const {
    std::vector<std::pair<std::string, std::string>> out;
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    out.reserve(by_symbol_.size());
    for (const auto& [key, entry] : by_symbol_) {
        const size_t nul = key.find('\0');
        if (nul == std::string::npos) continue;   // every key is built by index_key()
        out.emplace_back(key.substr(0, nul), key.substr(nul + 1));
    }
    std::sort(out.begin(), out.end());
    return out;
}

void ColumnarStore::gather_locked(uint64_t start_ns, uint64_t end_ns, std::string_view symbol,
                                  std::string_view exchange, std::optional<uint64_t> summary_at,
                                  Gathered& out) const {
    // Keep candidates in start order for the time merge's read frontier. Write order decides
    // ties independently (#279). Hold the generation until the files have been read (#165).
    out.reading = reader_generation_;
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return;
    out.found = true;
    if (summary_at.has_value()) {
        const auto& summaries = it->second.summaries;
        auto s = summaries.upper_bound(*summary_at);
        if (s != summaries.begin()) {
            --s;
            out.summary = std::make_pair(s->first, s->second);
            // The rows a read applies to it: the ones after its time (#272). It holds every row at
            // its time that the candidates gathered with it under this lock hold - a row published
            // since that is not in it falsifies it, out of the index before the row can be read
            // (book_summary.hpp) - so applying them again changed nothing, and it read the whole of
            // the segment the summary was made at, for the rows of that segment's last instant.
            start_ns = std::max(start_ns, after_instant(s->first));
        }
    }
    for (const auto& b : it->second.blocks) {
        if (b->min_ts_ns <= end_ns && b->max_ts_ns >= start_ns) out.blocks.push_back(b);
    }
    auto& segments = out.segments;
    for (const WidthTier& tier : it->second.tiers) {
        const auto& v = tier.segments;
        const size_t before = segments.size();
        const uint64_t from = start_ns > tier.widest_ns ? start_ns - tier.widest_ns : 0;
        auto first = std::lower_bound(
            v.begin(), v.end(), from,
            [](const SegmentMeta& m, uint64_t at) { return m.start_ts_ns < at; });
        for (auto i = first; i != v.end() && i->start_ts_ns <= end_ns; ++i) {
            if (i->end_ts_ns >= start_ns) segments.push_back(*i);
        }
        if (before != 0 && before != segments.size()) {
            std::inplace_merge(segments.begin(),
                               segments.begin() + static_cast<std::ptrdiff_t>(before),
                               segments.end(), segment_order_less);
        }
    }
}

ColumnarStore::TimeOrderedCost ColumnarStore::scan_by_time(
        uint64_t start_ns, uint64_t end_ns, std::string_view symbol, std::string_view exchange,
        ColumnSet columns, const RowFilter& filter,
        const std::function<bool(const SnapshotRow&)>& cb) const {
    Gathered g;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        gather_locked(start_ns, end_ns, symbol, exchange, std::nullopt, g);
    }
    return scan_gathered(g, start_ns, end_ns, symbol, exchange, columns, filter, cb);
}

ColumnarStore::TopsCost ColumnarStore::tops_by_time(
        uint64_t lo, uint64_t read_to, std::string_view symbol, std::string_view exchange,
        const std::function<void(const BookTop&)>& on_start,
        const std::function<bool(uint64_t, const BookTop&)>& on_instant) const {
    TopsCost cost;
    // What is read, taken under one lock (#243): the candidates of the rows of [lo, read_to], the
    // tracks that cover part of it and the summaries they end at. A track that a row published after
    // this falsifies is out of the index by then, and the candidates taken with it are the ones it
    // was true of.
    struct Span {
        uint64_t from_ts{0};
        uint64_t as_of{0};
        std::string track;
        std::string summary;   // the summary the track ends at; empty when the index holds none
    };
    Gathered g;
    std::vector<Span> spans;
    {
        std::shared_lock<std::shared_mutex> lock(index_mtx_);
        gather_locked(lo, read_to, symbol, exchange, std::nullopt, g);
        const auto it = by_symbol_.find(index_key(symbol, exchange));
        if (read_best_tracks_.load(std::memory_order_relaxed) && it != by_symbol_.end()) {
            const SymbolIndex& si = it->second;
            for (auto t = si.tracks.lower_bound(lo); t != si.tracks.end(); ++t) {
                if (t->second.from_ts >= read_to) continue;   // covers nothing of the range
                Span sp{t->second.from_ts, t->first, t->second.path, {}};
                if (const auto sm = si.summaries.find(t->first); sm != si.summaries.end()) {
                    sp.summary = sm->second;
                }
                spans.push_back(std::move(sp));
            }
        }
    }

    // The book, by price, where a stretch of rows needs one.
    std::map<int64_t, uint64_t, std::greater<>> bids;
    std::map<int64_t, uint64_t> asks;
    const auto apply = [&](const SnapshotRow& r) {
        auto set = [&](auto& side) {
            if (r.quantity == 0) {
                side.erase(r.price);
            } else {
                side.insert_or_assign(r.price, r.quantity);
            }
        };
        if (r.side == SIDE_BID) {
            set(bids);
        } else if (r.side == SIDE_ASK) {
            set(asks);
        }
    };
    const auto top_now = [&]() {
        BookTop t;
        if (!bids.empty()) {
            t.has_bid = true;
            t.bid = bids.begin()->first;
        }
        if (!asks.empty()) {
            t.has_ask = true;
            t.ask = asks.begin()->first;
        }
        return t;
    };
    BookTop in_force;
    bool started = false;
    const auto start = [&](const BookTop& t) {
        in_force = t;
        started = true;
        on_start(t);
    };
    // The candidates of [from, to] alone, in the order taken: a candidate's rank decides a tie on
    // the time, and the ones left out hold no row of the stretch.
    const auto narrowed = [&](uint64_t from, uint64_t to) {
        Gathered n;
        n.reading = g.reading;
        n.found = g.found;
        for (const SegmentMeta& m : g.segments) {
            if (m.end_ts_ns >= from && m.start_ts_ns <= to) n.segments.push_back(m);
        }
        for (const auto& b : g.blocks) {
            if (b->max_ts_ns >= from && b->min_ts_ns <= to) n.blocks.push_back(b);
        }
        return n;
    };
    ColumnSet columns;
    columns.add(QueryColumn::TimestampNs);
    columns.add(QueryColumn::Side);
    columns.add(QueryColumn::Price);
    columns.add(QueryColumn::Quantity);

    uint64_t x = lo;                // the first instant not yet read
    size_t next = 0;                // the first span not passed
    const Span* after = nullptr;    // the track just read, whose summary holds the book at x - 1
    bool have_book = false;         // whether bids and asks hold the book at x - 1
    for (;;) {
        while (next < spans.size() && spans[next].as_of < x) ++next;
        if (next < spans.size() && spans[next].from_ts < x) {
            // A track covers x: the best from its entries.
            const Span& sp = spans[next];
            BestTrack t;
            if (const std::string why = read_best_track(sp.track, t); why.empty()) {
                size_t i = 0;   // the entry in force just before x: the last one earlier than it
                while (i + 1 < t.entries.size() && t.entries[i + 1].timestamp_ns < x) ++i;
                if (!started) start(t.entries[i].top);
                ++cost.tracks;
                const uint64_t last = std::min(sp.as_of, read_to);
                for (++i; i < t.entries.size() && t.entries[i].timestamp_ns <= last; ++i) {
                    ++cost.track_entries;
                    in_force = t.entries[i].top;
                    if (!on_instant(t.entries[i].timestamp_ns, in_force)) {
                        cost.stopped = true;
                        return cost;
                    }
                }
                if (last >= read_to) return cost;
                x = sp.as_of + 1;
                after = &sp;
                have_book = false;
                ++next;
                continue;
            }
            // read_best_track() said why. The rows answer for its span, and the next track, if it
            // reads, takes over where it starts.
            OB_LOG_WARN("columnar", "best track %s unreadable: a series of %.*s.%.*s reads the rows of "
                                    "its span from %llu",
                        sp.track.c_str(), static_cast<int>(symbol.size()), symbol.data(),
                        static_cast<int>(exchange.size()), exchange.data(),
                        static_cast<unsigned long long>(x));
            ++next;
        }
        // A stretch of rows from x, from the book at x - 1: after a track, its summary's.
        if (!have_book) {
            bids.clear();
            asks.clear();
            bool loaded = false;
            if (after != nullptr && !after->summary.empty()) {
                BookSummary summary;
                if (read_book_summary(after->summary, summary).empty() &&
                    summary.header.as_of_ts == after->as_of) {
                    for (const SnapshotRow& r : summary.rows) apply(r);
                    loaded = true;
                }
            }
            if (!loaded && x > 0) {
                const PricedBook before = book_at_by_price(x - 1, symbol, exchange);
                for (const SnapshotRow& r : before.rows) apply(r);
                cost.before_read += before.cost.candidates;
                cost.before_skipped += before.cost.skipped;
            }
            have_book = true;
        }
        if (!started) start(top_now());
        // To the instant the next track starts at, whose best it holds, or to the end.
        uint64_t end = read_to;
        if (next < spans.size() && spans[next].from_ts >= x && spans[next].from_ts < end) {
            end = spans[next].from_ts;
        }
        uint64_t instant = 0;
        bool pending = false;
        bool going = true;
        const auto close_instant = [&]() {
            const BookTop t = top_now();
            if (t == in_force) return true;
            in_force = t;
            return on_instant(instant, t);
        };
        const TimeOrderedCost c = scan_gathered(
            narrowed(x, end), x, end, symbol, exchange, columns, RowFilter{},
            [&](const SnapshotRow& r) {
                if (pending && r.timestamp_ns != instant && !close_instant()) return going = false;
                instant = r.timestamp_ns;
                pending = true;
                apply(r);
                return true;
            });
        if (going && pending && !close_instant()) going = false;
        ++cost.row_stretches;
        cost.rows.candidates += c.candidates;
        cost.rows.blocks += c.blocks;
        cost.rows.kept += c.kept;
        cost.rows.delivered += c.delivered;
        cost.rows.max_held = std::max(cost.rows.max_held, c.max_held);
        cost.rows.skipped += c.skipped;
        cost.rows.rows_filtered += c.rows_filtered;
        if (!going) {
            cost.stopped = true;
            return cost;
        }
        if (end >= read_to) return cost;
        x = end + 1;
        after = nullptr;   // the book at x - 1 is the one the rows made
    }
}

ColumnarStore::TimeOrderedCost ColumnarStore::scan_gathered(
        const Gathered& g, uint64_t start_ns, uint64_t end_ns, std::string_view symbol,
        std::string_view exchange, ColumnSet columns, const RowFilter& filter,
        const std::function<bool(const SnapshotRow&)>& cb) const {
    columns.add(QueryColumn::TimestampNs);
    if (filter.has_price()) columns.add(QueryColumn::Price);
    if (filter.has_side()) columns.add(QueryColumn::Side);
    if (filter.has_level()) columns.add(QueryColumn::Level);
    TimeOrderedCost cost;
    if (!g.found) return cost;
    const std::vector<SegmentMeta>& segments = g.segments;
    const std::vector<std::shared_ptr<const RowBlock>>& blocks = g.blocks;
    cost.candidates = segments.size();
    cost.blocks = blocks.size();

    // Reading a segment early bounds how much the heap holds. Its position in that
    // traversal need not be its position among the writes at a shared instant (#279).
    // Only the out-of-order case needs a permutation. Blocks still rank after all segments.
    std::vector<size_t> ranks;
    if (const auto indices = write_permutation(segments); !indices.empty()) {
        ranks.resize(indices.size());
        for (size_t i = 0; i < indices.size(); ++i) ranks[indices[i]] = i;
        OB_LOG_DEBUG("columnar", "time merge uses write ranks for %zu segments", ranks.size());
    }

    // A run: one candidate's kept rows, by time, a tie in the order it holds them.
    struct Run {
        std::vector<SnapshotRow> rows;
        size_t pos{0};
        size_t rank{0};
    };
    std::vector<std::unique_ptr<Run>> runs;
    // The head of each run with rows left: the earliest time first, and at one time the lower
    // rank - the candidate scan() delivers first.
    struct Head {
        uint64_t ts;
        size_t rank;
        Run* run;
    };
    const auto later = [](const Head& a, const Head& b) {
        return a.ts != b.ts ? a.ts > b.ts : a.rank > b.rank;
    };
    std::vector<Head> heap;
    uint64_t held = 0;
    const auto add_run = [&](std::unique_ptr<Run> run) {
        if (run->rows.empty()) return;
        // A candidate whose rows arrived in time order - every one, unless a client gave event times
        // out of it - is in order already, and one pass says so: the sort is the stable one, so it
        // would leave such a run as it is, at n log n comparisons. Measured on a series of the book,
        // which reads every row of its range by price since #233.
        const auto by_time = [](const SnapshotRow& a, const SnapshotRow& b) {
            return a.timestamp_ns < b.timestamp_ns;
        };
        if (!std::is_sorted(run->rows.begin(), run->rows.end(), by_time)) {
            std::stable_sort(run->rows.begin(), run->rows.end(), by_time);
        }
        cost.kept += run->rows.size();
        held += run->rows.size();
        cost.max_held = std::max(cost.max_held, held);
        heap.push_back({run->rows.front().timestamp_ns, run->rank, run.get()});
        std::push_heap(heap.begin(), heap.end(), later);
        runs.push_back(std::move(run));
    };
    // Hands over every held row before `until`; false once `cb` has said to stop.
    const auto hand_over = [&](uint64_t until, bool all) {
        while (!heap.empty() && (all || heap.front().ts < until)) {
            std::pop_heap(heap.begin(), heap.end(), later);
            Head head = heap.back();
            heap.pop_back();
            Run& run = *head.run;
            const SnapshotRow& row = run.rows[run.pos++];
            --held;
            ++cost.delivered;
            if (!cb(row)) {
                cost.stopped = true;
                return false;
            }
            if (run.pos < run.rows.size()) {
                heap.push_back({run.rows[run.pos].timestamp_ns, run.rank, &run});
                std::push_heap(heap.begin(), heap.end(), later);
            } else {
                run.rows = {};   // its memory, now - the run itself goes with the read
            }
        }
        return true;
    };
    const auto read_segment_run = [&](size_t i) {
        // A segment the filter's proof leaves unread holds none of the rows asked for (#47 step 2);
        // its rank is still its own, so the others' ties are decided as before.
        if (!filter.empty() && cannot_hold(segments[i], filter)) {
            ++cost.skipped;
            return;
        }
        auto run = std::make_unique<Run>();
        run->rank = ranks.empty() ? i : ranks[i];
        const std::function<bool(const SnapshotRow&)> keep = [&](const SnapshotRow& row) {
            run->rows.push_back(row);
            return true;
        };
        read_segment_rows(segments[i], columns, start_ns, end_ns, filter, rows_to(keep),
                          ReadMode::kQuery, &cost.rows_filtered);
        add_run(std::move(run));
    };

    // First what has no start to wait for: the blocks, delivered after every segment, and any
    // segment whose recorded range is not its rows' (#166) - none after open_existing() repaired
    // them, but a row of one could be anywhere in time.
    const bool want_price = columns.has(QueryColumn::Price);
    const bool want_qty   = columns.has(QueryColumn::Quantity);
    const bool want_cnt   = columns.has(QueryColumn::OrderCount);
    const bool want_side  = columns.has(QueryColumn::Side);
    const bool want_level = columns.has(QueryColumn::Level);
    const bool want_seq   = columns.has(QueryColumn::SequenceNumber);
    for (size_t b = 0; b < blocks.size(); ++b) {
        auto run = std::make_unique<Run>();
        run->rank = segments.size() + b;
        for (const SnapshotRow& r : blocks[b]->rows) {
            if (r.timestamp_ns < start_ns || r.timestamp_ns > end_ns) continue;
            if (!filter.keeps(r.price, r.side, r.level_index)) {
                ++cost.rows_filtered;
                continue;
            }
            SnapshotRow row{};
            row.timestamp_ns = r.timestamp_ns;
            if (want_seq)   row.sequence_number = r.sequence_number;
            if (want_side)  row.side            = r.side;
            if (want_level) row.level_index     = r.level_index;
            if (want_price) row.price           = r.price;
            if (want_qty)   row.quantity        = r.quantity;
            if (want_cnt)   row.order_count     = r.order_count;
            run->rows.push_back(row);
        }
        add_run(std::move(run));
    }
    size_t unbounded = 0;
    for (size_t i = 0; i < segments.size(); ++i) {
        if (!segments[i].time_range_is_rows) {
            read_segment_run(i);
            ++unbounded;
        }
    }

    // Then the segments by their start: none read later holds a row before it.
    bool going = true;
    for (size_t i = 0; i < segments.size() && going; ++i) {
        if (!segments[i].time_range_is_rows) continue;
        going = hand_over(segments[i].start_ts_ns, false);
        if (going) read_segment_run(i);
    }
    if (going) hand_over(0, true);

    OB_LOG_DEBUG("columnar", "scan by time of %.*s.%.*s [%llu, %llu]: %zu segment(s), %zu read "
                             "first for a range that is not their rows', %zu block(s); %llu row(s) "
                             "kept, %llu handed over, at most %llu held%s",
                 static_cast<int>(symbol.size()), symbol.data(),
                 static_cast<int>(exchange.size()), exchange.data(),
                 static_cast<unsigned long long>(start_ns), static_cast<unsigned long long>(end_ns),
                 cost.candidates, unbounded, cost.blocks, static_cast<unsigned long long>(cost.kept),
                 static_cast<unsigned long long>(cost.delivered),
                 static_cast<unsigned long long>(cost.max_held),
                 cost.stopped ? ", ended by its reader" : "");
    return cost;
}

std::optional<std::pair<uint64_t, uint64_t>> ColumnarStore::time_span(
        std::string_view symbol, std::string_view exchange) const {
    std::shared_lock<std::shared_mutex> lock(index_mtx_);
    const auto it = by_symbol_.find(index_key(symbol, exchange));
    if (it == by_symbol_.end()) return std::nullopt;
    bool any = false;
    uint64_t lo = UINT64_MAX, hi = 0;
    for (const auto& b : it->second.blocks) {
        any = true;
        lo = std::min(lo, b->min_ts_ns);
        hi = std::max(hi, b->max_ts_ns);
    }
    for (const WidthTier& tier : it->second.tiers) {
        for (const SegmentMeta& m : tier.segments) {
            any = true;
            lo = std::min(lo, m.start_ts_ns);
            hi = std::max(hi, m.end_ts_ns);
        }
    }
    if (!any) return std::nullopt;
    return std::make_pair(lo, hi);
}

// ── open_existing ─────────────────────────────────────────────────────────────

std::optional<std::string> ColumnarStore::staged_exchange(const std::string& meta_path) const {
    SegmentMeta meta{};
    if (!parse_meta_json(meta_path, meta)) {
        OB_LOG_ERROR("columnar", "Cannot read the exchange from a staged segment");
        return std::nullopt;
    }
    return meta.exchange;
}

void ColumnarStore::open_existing() {
    std::unique_lock<std::shared_mutex> lock(index_mtx_);
    rebuild_index_locked();
}

void ColumnarStore::rebuild_index_locked() {
    by_symbol_.clear();
    indexed_dirs_.clear();
    indexed_count_ = 0;
    unsealed_rows_ = 0;
    last_rebuild_ranges_read_ = 0;
    last_rebuild_removed_ = {};

    if (!fs::exists(base_dir_)) return;

    // Recursively scan for meta.json files, and for what a range repair that did not finish left
    // beside them. Those are always safe to delete: the repair changes a meta.json only by renaming
    // one of them over it, so the meta.json beside it is the old one or the new one and whole.
    //
    // And for what a merge leaves (#165 part 2b): a working directory, which nothing published and
    // which is not descended into, and the inputs each merged segment names, which a crash between
    // its publication and their removal leaves beside it. Keyed by the path the input had.
    std::vector<fs::path> leftovers;
    std::vector<fs::path> staging;
    // More than one merged segment can name one path: a name comes back once its input is gone,
    // and the segment that took it can be merged in turn.
    std::unordered_multimap<std::string, SegmentInput> replaced;
    std::vector<SegmentMeta> found;
    std::vector<SegmentInput> inputs;
    // Merged segments short of their rows, with what they name: decided once every segment is found.
    std::vector<std::pair<SegmentMeta, std::vector<SegmentInput>>> short_merges;
    for (auto it = fs::recursive_directory_iterator(base_dir_);
         it != fs::recursive_directory_iterator(); ++it) {
        const auto& entry = *it;
        if (entry.is_directory()) {
            if (it.depth() >= kSegmentDepth && is_compacting_dir(entry.path().filename().string())) {
                staging.push_back(entry.path());
                it.disable_recursion_pending();
            }
            continue;
        }
        if (!entry.is_regular_file()) continue;
        if (entry.path().filename() == kRangeRepairFile) {
            leftovers.push_back(entry.path());
            continue;
        }
        if (entry.path().filename() != "meta.json") continue;

        SegmentMeta meta;
        if (!parse_meta_json(entry.path().string(), meta, &inputs)) continue;

        meta.dir_path = entry.path().parent_path().string();
        if (!inputs.empty()) {
            // A merged segment is published only once its files are on the device, so a short one
            // is a storage that did not keep what it acknowledged - and its inputs, where they are
            // still here, are what holds the rows. Decided below, once every segment is found.
            std::string why;
            if (!segment_holds_its_rows(meta, why)) {
                OB_LOG_WARN("columnar", "%s names %zu segment(s) it replaced and %s",
                            meta.dir_path.c_str(), inputs.size(), why.c_str());
                short_merges.emplace_back(std::move(meta), std::move(inputs));
                continue;
            }
        }
        const fs::path parent = entry.path().parent_path().parent_path();
        for (auto& in : inputs) {
            const std::string at = (parent / in.dir_name).string();
            replaced.emplace(at, std::move(in));
        }
        found.push_back(std::move(meta));
    }
    for (const auto& leftover : leftovers) {
        std::error_code ec;
        fs::remove(leftover, ec);
        OB_LOG_DEBUG("columnar", "removed %s, left by a range repair that did not finish%s",
                     leftover.string().c_str(), ec ? " (and could not remove it)" : "");
    }
    for (const auto& dir : staging) {
        std::error_code ec;
        fs::remove_all(dir, ec);
        ++last_rebuild_removed_.staging;
        OB_LOG_DEBUG("columnar", "removed %s, a merge nothing published%s", dir.string().c_str(),
                     ec ? " (and could not remove all of it)" : "");
    }
    // Before the inputs are told apart: a merge took an input with its range repaired, and a repair
    // that could not reach the disk is redone here first, so the input is compared with the range it
    // was merged with.
    repair_ranges_locked(found);

    // A short merged segment goes only when every input it names is here to hold its rows; with one
    // missing it is kept as it is - a scan skips what it cannot read whole, and what can be read of
    // it by hand is still on the disk. Its inputs stay either way.
    if (!short_merges.empty()) {
        std::unordered_map<std::string, const SegmentMeta*> by_dir;
        for (const SegmentMeta& m : found) by_dir.emplace(m.dir_path, &m);
        std::vector<SegmentMeta> kept_short;
        for (auto& [merged, named] : short_merges) {
            const fs::path parent = fs::path(merged.dir_path).parent_path();
            const bool all_here = std::all_of(named.begin(), named.end(), [&](const SegmentInput& in) {
                const auto m = by_dir.find((parent / in.dir_name).string());
                return m != by_dir.end() && in.names(*m->second);
            });
            if (all_here) {
                std::error_code ec;
                fs::remove_all(merged.dir_path, ec);
                ++last_rebuild_removed_.short_merges;
                OB_LOG_WARN("columnar", "removed %s: short of its rows, and every segment it replaced is "
                                        "here to hold them%s",
                            merged.dir_path.c_str(), ec ? " (and it could not all be removed)" : "");
            } else {
                OB_LOG_ERROR("columnar", "%s is short of its rows and not every segment it replaced is "
                                         "here: it is kept as it is, and a scan skips what it cannot "
                                         "read whole", merged.dir_path.c_str());
                kept_short.push_back(std::move(merged));
            }
        }
        for (auto& m : kept_short) found.push_back(std::move(m));
    }

    if (!replaced.empty()) {
        // An input is the directory the merged segment names *and* the segment it recorded: the
        // name alone comes back once an input is gone, with a later seal's rows under it.
        std::vector<SegmentMeta> kept;
        kept.reserve(found.size());
        for (auto& meta : found) {
            const auto [first, last] = replaced.equal_range(meta.dir_path);
            if (std::none_of(first, last, [&](const auto& r) { return r.second.names(meta); })) {
                kept.push_back(std::move(meta));
                continue;
            }
            std::error_code ec;
            fs::remove_all(meta.dir_path, ec);
            ++last_rebuild_removed_.superseded;
            OB_LOG_DEBUG("columnar", "removed %s: a merged segment beside it holds its rows%s",
                         meta.dir_path.c_str(), ec ? " (and could not remove all of it)" : "");
        }
        found.swap(kept);
    }
    if (last_rebuild_removed_.staging > 0 || last_rebuild_removed_.superseded > 0) {
        OB_LOG_INFO("columnar",
                    "a merge was cut short: removed %zu working director(ies) nothing published and "
                    "%zu segment(s) a merged segment beside them had replaced",
                    last_rebuild_removed_.staging, last_rebuild_removed_.superseded);
    }

    // Sorted after the repair, because the repair moves the ranges the order is taken from - and
    // sorted once, before being handed out per symbol, so building the index is not a sorted
    // insertion per segment.
    std::sort(found.begin(), found.end(), segment_order_less);
    size_t summaries = 0;
    for (auto& meta : found) {
        // The summaries in its directory (#233), each checked by its header alone: the prices are
        // read, and checked by their own CRC, when a read starts from one.
        const std::string key = index_key(meta.symbol, meta.exchange);
        const size_t before = by_symbol_.count(key) != 0 ? by_symbol_[key].summaries.size() : 0;
        const SegmentMeta copy = meta;
        insert_locked(std::move(meta));
        register_summaries_locked(copy);
        summaries += by_symbol_[key].summaries.size() - before;
    }
    if (summaries > 0) {
        OB_LOG_INFO("columnar", "%zu book summar%s found beside the segments", summaries,
                    summaries == 1 ? "y" : "ies");
    }
}

void ColumnarStore::repair_ranges_locked(std::vector<SegmentMeta>& found) {
    std::vector<SegmentMeta*> legacy;
    for (auto& meta : found) {
        if (!meta.time_range_is_rows) legacy.push_back(&meta);
    }
    if (legacy.empty()) return;

    const auto started = std::chrono::steady_clock::now();
    last_rebuild_ranges_read_ = legacy.size();

    size_t outside = 0;
    size_t unreadable = 0;
    std::string first_outside;
    std::vector<SegmentMeta*> corrected;
    corrected.reserve(legacy.size());
    for (SegmentMeta* meta : legacy) {
        std::vector<uint64_t> ts;
        if (!read_timestamps(*meta, ts) || ts.empty() || ts.size() != meta->row_count) {
            // scan() needs this column for every query, so it skips the segment whatever its
            // range says; there is nothing to correct and nothing a guess would improve.
            ++unreadable;
            OB_LOG_WARN("columnar",
                        "segment %s: its ts.col could not be read as %llu row(s) (%zu read), so "
                        "its recorded range stays [%llu, %llu]",
                        meta->dir_path.c_str(), static_cast<unsigned long long>(meta->row_count),
                        ts.size(), static_cast<unsigned long long>(meta->start_ts_ns),
                        static_cast<unsigned long long>(meta->end_ts_ns));
            continue;
        }
        const auto [lo, hi] = std::minmax_element(ts.begin(), ts.end());
        if (*lo < meta->start_ts_ns || *hi > meta->end_ts_ns) {
            // A row outside the range it recorded: a query asking for that row skipped this
            // segment, and retention judged it by a row that was not its newest.
            ++outside;
            if (first_outside.empty()) first_outside = meta->dir_path;
            OB_LOG_DEBUG("columnar", "segment %s: recorded [%llu, %llu], its rows span [%llu, %llu]",
                         meta->dir_path.c_str(),
                         static_cast<unsigned long long>(meta->start_ts_ns),
                         static_cast<unsigned long long>(meta->end_ts_ns),
                         static_cast<unsigned long long>(*lo),
                         static_cast<unsigned long long>(*hi));
        }
        // In the index always, whatever happens on disk below. `last_row_ts_ns` stays what the
        // file said, which for this format is its recorded end.
        meta->start_ts_ns        = *lo;
        meta->end_ts_ns          = *hi;
        meta->time_range_is_rows = true;
        corrected.push_back(meta);
    }

    // On disk, in batches: every corrected meta.json of a batch is written beside the old one, one
    // syncfs() takes them all to the device, and only then is each renamed over its meta.json. A
    // file each through write_file_atomically() would be the same guarantee at an fsync of the file
    // and one of its directory per segment - and this touches every segment written before #166.
    // The syncfs() of each batch also makes the previous batch's renames durable; the last batch's
    // get one more.
    size_t persisted = 0;
    size_t not_persisted = 0;
    const int dir_fd = ::open(base_dir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    constexpr size_t kBatch = 4096;
    for (size_t first = 0; first < corrected.size(); first += kBatch) {
        const size_t last = std::min(corrected.size(), first + kBatch);
        std::vector<SegmentMeta*> written;
        written.reserve(last - first);
        for (size_t i = first; i < last; ++i) {
            SegmentMeta* meta = corrected[i];
            const std::string content = meta_json(*meta);
            try {
                // Through write_file_checked(), whose open is marked for the flush's syncfs(): here
                // the syncfs() is the one below, before the rename publishes the file.
                write_file_checked(meta->dir_path + "/" + kRangeRepairFile, content.data(),
                                   content.size());
                written.push_back(meta);
            } catch (const std::exception& e) {
                ++not_persisted;
                OB_LOG_DEBUG("columnar", "range repair of %s stays in memory: %s",
                             meta->dir_path.c_str(), e.what());
            }
        }
        if (written.empty()) continue;
        const int sync_err = dir_fd < 0 ? EBADF : (::syncfs(dir_fd) == 0 ? 0 : errno);
        if (sync_err != 0) {
            for (SegmentMeta* meta : written) {
                std::error_code ec;
                fs::remove(meta->dir_path + "/" + kRangeRepairFile, ec);
            }
            not_persisted += written.size();
            OB_LOG_WARN("columnar",
                        "the range repair could not sync %zu corrected meta.json file(s) (%s): they "
                        "are corrected in memory and will be repaired again at the next start",
                        written.size(), std::strerror(sync_err));
            continue;
        }
        for (SegmentMeta* meta : written) {
            const std::string tmp = meta->dir_path + "/" + kRangeRepairFile;
            const std::string dst = meta->dir_path + "/meta.json";
            if (::rename(tmp.c_str(), dst.c_str()) == 0) {
                ++persisted;
            } else {
                const int err = errno;
                std::error_code ec;
                fs::remove(tmp, ec);
                ++not_persisted;
                OB_LOG_DEBUG("columnar", "range repair of %s stays in memory: rename: %s",
                             meta->dir_path.c_str(), std::strerror(err));
            }
        }
    }
    if (persisted > 0 && dir_fd >= 0 && ::syncfs(dir_fd) != 0) {
        // The renames may not survive a power cut. Nothing is lost if they do not: each segment
        // then has its old meta.json, and the next start repairs it again.
        OB_LOG_WARN("columnar", "the range repair's last sync failed (%s): %zu repaired meta.json "
                                "file(s) may be repaired again at the next start",
                    std::strerror(errno), persisted);
    }
    if (dir_fd >= 0) ::close(dir_fd);

    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started).count();
    const std::string first_note =
        first_outside.empty() ? std::string() : " (the first: " + first_outside + ")";
    OB_LOG_INFO("columnar",
                "%zu segment(s) written before #166 were read for their time range in %lld ms: %zu "
                "held rows outside the range they recorded%s, %zu repaired on disk, %zu only in "
                "memory, %zu unreadable",
                legacy.size(), static_cast<long long>(ms), outside, first_note.c_str(),
                persisted, not_persisted, unreadable);
}

bool ColumnarStore::replace_from_staging(const std::string& staging_dir,
                                         const std::vector<std::string>& relative_paths) {
    std::unique_lock<std::shared_mutex> lock(index_mtx_);

    // The index goes first, so that nothing below is describing directories it names. A scan
    // waits on this same mutex and then reads the store this function leaves behind.
    by_symbol_.clear();
    indexed_dirs_.clear();
    indexed_count_ = 0;
    unsealed_rows_ = 0;
    rolled_segments_.clear();
    has_active_segment_ = false;
    active_row_count_   = 0;

    std::error_code ec;
    const fs::path staging = fs::absolute(fs::path(staging_dir), ec);

    size_t removed = 0;
    for (auto& entry : fs::directory_iterator(base_dir_, ec)) {
        if (!entry.is_directory(ec)) continue;               // repl_state.txt and friends
        const std::string name = entry.path().filename().string();
        if (name.rfind("wal_", 0) == 0) continue;            // WAL files and wal_identity
        const fs::path here = fs::absolute(entry.path(), ec);
        if (!staging.empty() && here == staging) continue;   // the files we are about to install
        OB_LOG_DEBUG("columnar", "replace_from_staging: removing stale segment directory '%s'",
                     entry.path().string().c_str());
        fs::remove_all(entry.path(), ec);
        if (ec) {
            OB_LOG_ERROR("columnar",
                         "replace_from_staging: cannot remove '%s': %s — the store now holds "
                         "part of what was here and part of what is arriving",
                         entry.path().string().c_str(), ec.message().c_str());
            rebuild_index_locked();
            return false;
        }
        ++removed;
    }

    size_t installed = 0;
    for (const auto& rel : relative_paths) {
        const fs::path src = fs::path(staging_dir) / rel;
        const fs::path dst = fs::path(base_dir_) / rel;
        fs::create_directories(dst.parent_path(), ec);
        fs::rename(src, dst, ec);
        if (ec) {
            // Cross-device staging: copy then remove.
            // OB_DURABLE: an installed snapshot file - Engine::install_snapshot() syncs the data
            // directory before anything records the snapshot's position (#162).
            std::error_code copy_ec;
            fs::copy_file(src, dst, fs::copy_options::overwrite_existing, copy_ec);
            if (copy_ec) {
                OB_LOG_ERROR("columnar",
                             "replace_from_staging: cannot install '%s': %s",
                             rel.c_str(), copy_ec.message().c_str());
                rebuild_index_locked();
                return false;
            }
            fs::remove(src, copy_ec);
        }
        ++installed;
    }

    rebuild_index_locked();
    OB_LOG_INFO("columnar",
                "Store replaced from staging: removed %zu stale directory/ies, installed %zu "
                "file(s), index now holds %zu segment(s)",
                removed, installed, indexed_count_);
    return true;
}

// ── merge_segments ────────────────────────────────────────────────────────────

std::vector<SegmentMeta> ColumnarStore::take_rolled_segments() {
    std::unique_lock<std::shared_mutex> lock(index_mtx_);
    std::vector<SegmentMeta> taken;
    taken.swap(rolled_segments_);
    return taken;
}

size_t ColumnarStore::merge_segments(const std::vector<SegmentMeta>& new_segments) {
    if (new_segments.empty()) return 0;
    std::unique_lock<std::shared_mutex> lock(index_mtx_);

    size_t refused = 0;
    std::vector<std::string> falsified;
    for (const auto& meta : new_segments) {
        // Defence in depth, not the fix. Since #136 a directory belongs to one segment rather
        // than to one event-time span, so two flushes covering the same span get two
        // directories and cannot reach here; what remains is the same meta merged twice, which
        // is a caller mistake. The message below used to name a cause — "two flush paths raced"
        // — that stopped being the only way here the moment #105 let a client choose its own
        // event time, and it sent a reader hunting a race that had not happened. It reports
        // the state now and leaves the cause to whoever has the rest of the log.
        //
        // A set lookup and an insertion into this symbol's segments (#165), where it was a
        // comparison with every segment of every symbol and then a sort of all of them - under the
        // engine's lock, once a tick.
        if (!insert_locked(meta)) {
            OB_LOG_ERROR("columnar",
                         "Refusing to merge a segment already in the index: dir=%s rows=%llu. "
                         "Merging it would make every client read those rows twice",
                         meta.dir_path.c_str(),
                         static_cast<unsigned long long>(meta.row_count));
            ++refused;
            continue;
        }
        // Its rows went in with it, not through publish_blocks() - the embedded engine's flush (C
        // API) - so a summary as of its first row or later does not hold them (#278).
        falsify_summaries_locked(by_symbol_[index_key(meta.symbol, meta.exchange)], meta.start_ts_ns,
                                 falsified);
    }
    lock.unlock();
    if (!falsified.empty()) {
        report_falsified(falsified, "a segment merged into the index holds a row at or before the time "
                                    "each is as of");
    }
    return refused;
}

// ── delete_expired_segments ───────────────────────────────────────────────────

std::pair<size_t, size_t> ColumnarStore::delete_expired_segments(uint64_t cutoff_ns) {
    if (cutoff_ns == 0) {
        return {0, 0};
    }

    // Decided and taken out of the index under the lock, measured and deleted without it (#165).
    // The sweep used to hold the index's lock - which every query takes - through the size walk
    // and the remove_all() of every expired directory. A query that copied a segment before it was
    // taken out may still find it being deleted; scan() tells that from a missing file by asking
    // whether the segment is still indexed.
    std::vector<SegmentMeta> expired;
    {
        std::unique_lock<std::shared_mutex> lock(index_mtx_);
        for (auto it = by_symbol_.begin(); it != by_symbol_.end();) {
            auto& tiers = it->second.tiers;
            for (auto tier = tiers.begin(); tier != tiers.end();) {
                auto& v = tier->segments;
                // A segment that ends before the cutoff starts before it too, so every expired one
                // is in the prefix of segments starting before the cutoff.
                const auto limit = std::lower_bound(
                    v.begin(), v.end(), cutoff_ns,
                    [](const SegmentMeta& m, uint64_t at) { return m.start_ts_ns < at; });
                // Kept first and in order, expired after them and in order.
                const auto kept_end = std::stable_partition(
                    v.begin(), limit,
                    [&](const SegmentMeta& m) { return m.end_ts_ns >= cutoff_ns; });
                for (auto i = kept_end; i != limit; ++i) {
                    drop_summaries_in_locked(it->second, i->dir_path);
                    it->second.erase_rank(i->write_order);
                    indexed_dirs_.erase(i->dir_path);
                    expired.push_back(std::move(*i));
                }
                indexed_count_ -= static_cast<size_t>(limit - kept_end);
                v.erase(kept_end, limit);
                tier = v.empty() ? tiers.erase(tier) : std::next(tier);
            }
            it = (tiers.empty() && it->second.blocks.empty()) ? by_symbol_.erase(it) : std::next(it);
        }
    }
    // Oldest first, as this has always deleted.
    std::sort(expired.begin(), expired.end(), segment_order_less);

    size_t segments_deleted = 0;
    size_t bytes_reclaimed = 0;
    for (auto& meta : expired) {
        // Compute directory size before deletion.
        size_t dir_bytes = 0;
        std::error_code ec;
        for (auto& entry : fs::recursive_directory_iterator(meta.dir_path, ec)) {
            if (entry.is_regular_file(ec)) {
                dir_bytes += static_cast<size_t>(entry.file_size(ec));
            }
        }

        // Attempt to remove the segment directory.
        std::error_code rm_ec;
        fs::remove_all(meta.dir_path, rm_ec);
        if (rm_ec) {
            OB_LOG_ERROR("retention", "failed to delete segment %s: %s - it stays in the index",
                meta.dir_path.c_str(), rm_ec.message().c_str());
            // Back in the index, since deletion failed: the next sweep tries again.
            std::unique_lock<std::shared_mutex> lock(index_mtx_);
            insert_locked(std::move(meta));
            continue;
        }

        ++segments_deleted;
        bytes_reclaimed += dir_bytes;

        // How far past the cutoff the segment's newest row is - which this line used to call
        // the segment's age. It is not: a segment 25 hours old under a 24-hour retention is an
        // hour past it. And while the cutoff was a count from boot (#163) it said
        // `age=4626822.4h` of a segment written a second before.
        const uint64_t past_ns = (cutoff_ns > meta.end_ts_ns) ? (cutoff_ns - meta.end_ts_ns) : 0;
        OB_LOG_INFO("retention",
                    "deleted segment %s: its newest row is %.1f h past the retention, %zu bytes",
                    meta.dir_path.c_str(), static_cast<double>(past_ns) / 3.6e12, dir_bytes);
    }

    return {segments_deleted, bytes_reclaimed};
}

// ── remove_segments ───────────────────────────────────────────────────────────

size_t ColumnarStore::remove_segments(const std::vector<std::string>& dirs) {
    if (dirs.empty()) return 0;
    std::unique_lock<std::shared_mutex> lock(index_mtx_);
    // A set, not a search of the list per segment: at a start after a crash the list is every
    // segment the last flush wrote, one per active symbol.
    const std::unordered_set<std::string> wanted(dirs.begin(), dirs.end());
    size_t removed = 0;
    for (auto it = by_symbol_.begin(); it != by_symbol_.end();) {
        auto& tiers = it->second.tiers;
        for (auto tier = tiers.begin(); tier != tiers.end();) {
            auto& v = tier->segments;
            std::vector<SegmentMeta> remaining;
            remaining.reserve(v.size());
            for (auto& meta : v) {
                if (wanted.count(meta.dir_path) == 0) {
                    remaining.push_back(std::move(meta));
                    continue;
                }
                std::error_code ec;
                fs::remove_all(meta.dir_path, ec);
                if (ec) {
                    OB_LOG_ERROR("columnar", "cannot remove segment %s: %s - it stays in the index",
                                 meta.dir_path.c_str(), ec.message().c_str());
                    remaining.push_back(std::move(meta));
                    continue;
                }
                OB_LOG_DEBUG("columnar", "removed segment %s", meta.dir_path.c_str());
                drop_summaries_in_locked(it->second, meta.dir_path);
                it->second.erase_rank(meta.write_order);
                indexed_dirs_.erase(meta.dir_path);
                --indexed_count_;
                ++removed;
            }
            v = std::move(remaining);
            tier = v.empty() ? tiers.erase(tier) : std::next(tier);
        }
        it = (tiers.empty() && it->second.blocks.empty()) ? by_symbol_.erase(it) : std::next(it);
    }
    return removed;
}

// ── close ─────────────────────────────────────────────────────────────────────

void ColumnarStore::close() {
    if (has_active_segment_ && active_row_count_ > 0) {
        flush_segment();
    }
    has_active_segment_ = false;
}

} // namespace ob
