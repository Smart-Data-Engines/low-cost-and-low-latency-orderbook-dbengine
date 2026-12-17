#include "orderbook/response_formatter.hpp"
#include "orderbook/capabilities.hpp"
#include "orderbook/compression.hpp"
#include "orderbook/decimal_text.hpp"
#include "orderbook/logger.hpp"
#include "orderbook/version.hpp"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cstring>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace ob {

// ── Helpers ───────────────────────────────────────────────────────────────────

// The row header used to be a literal here. It is generated from `column_name()` now, so the
// literal was dead - and clang says so where GCC does not: `-Wunused-const-variable` fires for a
// `static constexpr` at namespace scope, which is how the `fuzz` and `clang-build` jobs found it.
// The note it carried about why `sequence_number` goes last moved to the table that now decides
// that order, in `src/query_columns.cpp`.

static constexpr std::string_view kAggHeader = "name\tvalue\tscale";

static constexpr std::string_view kStatusHeader =
    "sessions\tqueries\tinserts\tpending_rows\twal_file\tsegments\tsymbols";

/// Split a string_view by a single-character delimiter.
static std::vector<std::string_view> split(std::string_view sv, char delim) {
    std::vector<std::string_view> parts;
    size_t start = 0;
    while (start <= sv.size()) {
        auto pos = sv.find(delim, start);
        if (pos == std::string_view::npos) {
            parts.push_back(sv.substr(start));
            break;
        }
        parts.push_back(sv.substr(start, pos - start));
        start = pos + 1;
    }
    return parts;
}

// ── format_query_response ─────────────────────────────────────────────────────

/// Widest a `SELECT *` row can be: every field at its type's limit, six tabs and a newline.
///
///   timestamp_ns 20 + price 20 (19 digits and a sign) + quantity 20 + order_count 10
///   + side 3 + level 5 + sequence_number 20  =  98, plus 7 separators.
///
/// It is the size of the stack buffer and **not** the worst case any more: a query may name the
/// same column more than once, so `SELECT sequence_number, sequence_number, ...` needs 21 bytes
/// per repeat and would run off the end of a buffer sized for seven distinct columns. The row
/// buffer is sized from the query's own column list, and this is the point at which it stops
/// fitting on the stack.
static constexpr size_t kMaxQueryRowBytes = 105;

/// Append `value` and then `sep`, without constructing a string for either.
///
/// `std::to_chars` writes into a caller's buffer and does not allocate, which is the whole reason
/// this is here: the version before it called `std::to_string` seven times a row, so a 4,000-row
/// answer built 28,000 temporary strings. Measured with `perf` on an m9g.xlarge over 16,000 of the
/// comparative benchmark's time-range query, `format_query_response` was **22.96%** of the
/// profile against **2.70%** for `ColumnarStore::scan` - the response cost eight times the read it
/// came from - and the temporaries were visible beside it as `basic_string::_M_construct` at
/// 5.53%, `memcpy` at 24.27%, and malloc/free at 6.84%. After this, three of those five symbols
/// are not in the profile at all.
///
/// It is `decimal_text::put()` since #251, which writes the digits eight at a time where it has
/// `decimal_text::kWriteRoom` bytes, and every buffer a reply's rows are written into keeps that much
/// past its widest row: a full-range `SELECT` of 100 000 rows spent 70% of the server's time in
/// `to_chars`'s digits. With less room left they are `to_chars`'s, the same bytes.
template <typename T>
static char* put_field(char* p, char* end, T value, char sep) {
    return decimal_text::put(p, end, value, sep);
}

/// One field of one row, chosen by column. Separated from the loop so that the seven-column path
/// and a narrowed one cannot disagree about what a column means.
static char* put_column(char* p, char* end, const QueryResult& r, QueryColumn c, char sep) {
    switch (c) {
        case QueryColumn::TimestampNs:    return put_field(p, end, r.timestamp_ns,    sep);
        case QueryColumn::Price:          return put_field(p, end, r.price,           sep);
        case QueryColumn::Quantity:       return put_field(p, end, r.quantity,        sep);
        case QueryColumn::OrderCount:     return put_field(p, end, r.order_count,     sep);
        case QueryColumn::Side:           return put_field(p, end, r.side,            sep);
        case QueryColumn::Level:          return put_field(p, end, r.level,           sep);
        case QueryColumn::SequenceNumber: return put_field(p, end, r.sequence_number, sep);
    }
    // No `default`, so a column added to the enum and not to this switch is a build error rather
    // than a field that silently goes missing from every response.
    return p;
}

/// The seven-column row, unrolled.
///
/// A duplicate of what the loop below does, and it is here because measuring said so rather than
/// because it looked faster. With only the general loop, `SELECT *` - the shape the published
/// comparative table measures - cost **24% more cycles inside this function** over 16,000 of that
/// query on an m9g.xlarge (2.107 G to 2.621 G), while every other symbol stayed flat. Seven
/// straight-line calls inline; a loop that picks the field by a value cannot, however cheap the
/// switch is.
///
/// The two paths are pinned against each other by a test that formats each column alone through
/// the loop and compares it with the same field cut out of this one's output.
static char* put_seven(char* p, char* end, const QueryResult& r) {
    p = put_field(p, end, r.timestamp_ns,    '\t');
    p = put_field(p, end, r.price,           '\t');
    p = put_field(p, end, r.quantity,        '\t');
    p = put_field(p, end, r.order_count,     '\t');
    p = put_field(p, end, r.side,            '\t');
    p = put_field(p, end, r.level,           '\t');
    p = put_field(p, end, r.sequence_number, '\n');
    return p;
}

/// The same two, from row `i` of a batch's columns (OB-12): each field the type the `QueryResult`
/// path formats it as - the sequence number unsigned, as `QueryResult::sequence_number` is - so the
/// bytes cannot differ between the two. A row answer's batch holds every column the shape names.
static char* put_seven(char* p, char* end, const RowBatch& b, uint32_t i) {
    p = put_field(p, end, b.ts[i],                           '\t');
    p = put_field(p, end, b.price[i],                        '\t');
    p = put_field(p, end, b.qty[i],                          '\t');
    p = put_field(p, end, b.cnt[i],                          '\t');
    p = put_field(p, end, b.side[i],                         '\t');
    p = put_field(p, end, b.level[i],                        '\t');
    p = put_field(p, end, static_cast<uint64_t>(b.seq[i]), '\n');
    return p;
}

static_assert(sizeof(RepeatedText::text) == decimal_text::kWriteRoom,
              "a repeated field's text is copied a word store's room at a time");

/// `v` and `sep` at `p`, which has a word store's room past the widest field (#251) - from the text the
/// field wrote last when `v` is the value it wrote, written and kept there when it is not (#291). The same
/// bytes either way: the text kept is what the writer wrote for that value and separator.
[[gnu::always_inline]] inline char* put_repeating(char* p, uint64_t v, char sep, RepeatedText& f) {
    if (v == f.value && f.length != 0) {
        std::memcpy(p, f.text, sizeof f.text);
        return p + f.length;
    }
    char* const end = decimal_text::put_in_room(p, v, sep);
    std::memcpy(f.text, p, sizeof f.text);
    f.value  = v;
    f.length = static_cast<uint32_t>(end - p);
    return end;
}

/// The seven of a result at `p`, with a row's room and a word store's past it: the time and the sequence
/// number from the last row's text when they repeat it (#291), as a book's rows all do.
static char* put_seven_repeating(char* p, const QueryResult& r, RowRepeats& rr) {
    p = put_repeating(p, r.timestamp_ns, '\t', rr.ts);
    p = decimal_text::put_in_room(p, r.price,       '\t');
    p = decimal_text::put_in_room(p, r.quantity,    '\t');
    p = decimal_text::put_in_room(p, r.order_count, '\t');
    p = decimal_text::put_in_room(p, r.side,        '\t');
    p = decimal_text::put_in_room(p, r.level,       '\t');
    p = put_repeating(p, r.sequence_number, '\n', rr.seq);
    return p;
}

static char* put_column(char* p, char* end, const RowBatch& b, uint32_t i, QueryColumn c, char sep) {
    switch (c) {
        case QueryColumn::TimestampNs:    return put_field(p, end, b.ts[i],                         sep);
        case QueryColumn::Price:          return put_field(p, end, b.price[i],                      sep);
        case QueryColumn::Quantity:       return put_field(p, end, b.qty[i],                        sep);
        case QueryColumn::OrderCount:     return put_field(p, end, b.cnt[i],                        sep);
        case QueryColumn::Side:           return put_field(p, end, b.side[i],                       sep);
        case QueryColumn::Level:          return put_field(p, end, b.level[i],                      sep);
        case QueryColumn::SequenceNumber: return put_field(p, end, static_cast<uint64_t>(b.seq[i]), sep);
    }
    return p;
}

/// The narrowed path, deliberately out of line.
///
/// Not a style choice, and not where this started. With both loops inlined into
/// `format_query_response` the function grew from 919 instructions to 1672, past what GCC will
/// keep inlining into - and what it stopped inlining was `std::to_chars`. It shows up in the
/// profile as `std::__to_chars_i`, **6.71% of the server**, a symbol that does not appear at all
/// in the build before projection. Formatting `SELECT *` cost 2.134 G cycles before and 2.460 G
/// after, up 15%, for a response whose bytes did not change.
///
/// Out of line, the hot path is the size it was and `to_chars` inlines into it again. The cost
/// lands on the narrowed query instead: one call per response, which is nothing beside the
/// thousands of rows inside it.
[[gnu::noinline]] static void format_narrow_rows(std::string& out,
                                                 const std::vector<QueryResult>& rows,
                                                 const std::vector<QueryColumn>& columns) {
    // One allocation for the whole response, sized from this query's own list because a repeated
    // column repeats its width - `SELECT sequence_number, sequence_number, ...` at twenty repeats
    // needs 420 bytes where seven distinct columns need 105. Past it the room put_field() writes its
    // digits a word at a time in (#251).
    std::vector<char> buf(max_row_bytes(columns) + decimal_text::kWriteRoom);
    char* const buf_end = buf.data() + buf.size();
    const size_t last = columns.size() - 1;
    for (const auto& r : rows) {
        char* p = buf.data();
        for (size_t i = 0; i < columns.size(); ++i) {
            p = put_column(p, buf_end, r, columns[i], i == last ? '\n' : '\t');
        }
        out.append(buf.data(), static_cast<size_t>(p - buf.data()));
    }
}

std::string format_query_response(const std::vector<QueryResult>& rows,
                                  const std::vector<QueryColumn>& columns) {
    std::string out;
    // 64 rather than `kMaxQueryRowBytes`: measured on the comparative benchmark's dataset a row is
    // **43 bytes** for all seven columns, so 64 leaves half again and reserves 1.6x what is used
    // rather than 2.4x. A narrower answer over-reserves, which costs one allocation of unused
    // bytes and no copying; under-reserving costs a copy of everything written so far, and
    // growing is what the 24.27% of that profile spent in `memcpy` was.
    out.reserve(96 + rows.size() * 64);

    out += "OK\n";
    for (size_t i = 0; i < columns.size(); ++i) {
        if (i != 0) out += '\t';
        out += column_name(columns[i]);
    }
    out += '\n';

    // One buffer for the row and one append for it: thirteen appends a row was thirteen chances
    // to grow the string and thirteen calls into its bookkeeping.
    //
    // The canonical seven are written here, unrolled, into a fixed local array - the shape this
    // had before projection, and it took three measurements to get back to it. A shared loop was
    // 24% more cycles; unrolling the row writer inside a shared loop left ~5%, because the buffer
    // had become a pointer that might point at the heap; and moving the narrow path out of line
    // is what let `to_chars` inline again.
    if (columns == all_query_columns()) {
        char line[kMaxQueryRowBytes + decimal_text::kWriteRoom];
        for (const auto& r : rows) {
            char* p = put_seven(line, line + sizeof(line), r);
            out.append(line, static_cast<size_t>(p - line));
        }
    } else if (!columns.empty()) {
        format_narrow_rows(out, rows, columns);
    }
    // An empty column list emits a header of nothing and a row of nothing, which is what asking
    // for no columns means. Not reachable from the parser, which requires at least one item.

    out += '\n'; // empty line terminator
    return out;
}

// ── QueryResponseBuilder ──────────────────────────────────────────────────────

std::string format_bucket_header(const QueryShape& shape) {
    std::string out = "bucket_ns";
    for (const QueryShape::BucketColumn& c : shape.bucket_columns) {
        out += '\t';
        out += c.text;
        out += '/';
        out += std::to_string(c.scale);
    }
    return out;
}

QueryResponseBuilder::QueryResponseBuilder(const QueryShape& shape) : shape_(shape) {}

QueryResponseBuilder::QueryResponseBuilder(const QueryShape& shape, std::string room)
    : shape_(shape), out_(std::move(room)) {
    out_.clear();
}

QueryResponseBuilder::QueryResponseBuilder(const QueryShape& shape, std::string room,
                                           AnswerCeiling ceiling)
    : shape_(shape), out_(std::move(room)), ceiling_(ceiling) {
    out_.clear();
}

QueryResponseBuilder::~QueryResponseBuilder() = default;

void QueryResponseBuilder::start_buckets() {
    started_ = true;
    buckets_ = true;
    out_.reserve(1024);
    out_ += "OK\n";
    out_ += format_bucket_header(shape_);
    out_ += '\n';
}

void QueryResponseBuilder::add_bucket(const QueryResult& r) {
    // The bucket's start, then its values in the header's order; NULL for one with nothing to
    // compute it from, as the live book's aggregates answer (#44).
    out_ += std::to_string(r.timestamp_ns);
    for (const AggValue& v : r.agg_values) {
        out_ += '\t';
        if (v.empty) {
            out_ += "NULL";
        } else {
            out_ += std::to_string(v.value);
        }
    }
    out_ += '\n';
}

void QueryResponseBuilder::start(const QueryResult& first) {
    started_ = true;
    if (shape_.is_buckets) {
        start_buckets();
        return;
    }
    if (!first.agg_values.empty()) {
        aggregate_  = true;
        aggregates_ = first.agg_values;
        return;
    }
    start_rows();
}

void QueryResponseBuilder::start_rows() {
    started_ = true;
    if (ceiling_.lz4) {
        // The frame is what a compressed session sends and what has to fit (#257), so it is built
        // from the first row: in the session's room, which it hands back as the send buffer, and the
        // text in a string of its own that each spill empties. The frame's doubling stops at the
        // ceiling and a spill past it, which a frame that passes the ceiling is refused at.
        const size_t frame_ceiling =
            ceiling_.bytes == 0 ? 0 : ceiling_.bytes + kSpillBytes + kSpillBytes / 16;
        frame_ = std::make_unique<Lz4FrameWriter>(std::move(out_), frame_ceiling);
        out_ = std::string();
    }
    // Not reserved from a count, as format_query_response() is: no count exists until the scan
    // ends. A string that doubles copies what it holds about once over in all, where the vector of
    // rows it replaces copied 64 bytes a row each time it grew and was read once more to format.
    out_.reserve(4096);
    out_ += "OK\n";
    const auto& columns = shape_.columns;
    for (size_t i = 0; i < columns.size(); ++i) {
        if (i != 0) out_ += '\t';
        out_ += column_name(columns[i]);
    }
    out_ += '\n';
    all_seven_ = columns == all_query_columns();
    rows_      = true;
    used_      = out_.size();
    row_bytes_ = all_seven_ ? kMaxQueryRowBytes : max_row_bytes(columns);
    if (ceiling_.bytes != 0 && !frame_) {
        // The text never needs room past the ceiling and the batch that passes it (#257): doubling
        // stops there, so an answer refused at 64 MiB was not first given 128 to grow into.
        capacity_ceiling_ = ceiling_.bytes + 1 + kScanBatchRows * row_bytes_ + decimal_text::kWriteRoom;
    }
    room_for_a_row();
}

// The rows are written where the reply ends, so the reply has to be longer than its rows ahead of
// them - by the widest row and the room put_field() writes its digits a word at a time in (#251).
// Grown by doubling, as an appended string grows: the bytes past `used_` are nothing anybody reads,
// and finish() cuts them off.
void QueryResponseBuilder::room_for_a_row() {
    const size_t room = row_bytes_ + decimal_text::kWriteRoom;
    if (out_.size() - used_ >= room) return;
    grow_to(std::max(out_.size() * 2, used_ + room));
}

// Within the string's capacity, exactly `n`: `resize()` zeroes what it adds, and what a batch adds is
// room for its widest rows, of which its rows use about half, so growing by doubling zeroed up to
// twice what was written. Past the capacity, twice the capacity first, so that what was written is
// copied a number of times that grows with the logarithm of the reply, not with its batches (#253).
void QueryResponseBuilder::grow_to(size_t n) {
    if (n > out_.capacity()) out_.reserve(capacity_for(n));
    out_.resize(n);
}

// Doubling, as a string grows - but under a ceiling, once doubling reaches kJumpBytes, the capacity
// is the ceiling and a batch past it at once (#257). Each doubling copied what was written into a
// string twice its size, and the last one, at 32 MiB, held 96 MiB to answer 64; the pages of the
// capacity nobody writes are never touched, so they are address space, not memory.
size_t QueryResponseBuilder::capacity_for(size_t n) const {
    size_t want = std::max(out_.capacity() * 2, n);
    if (capacity_ceiling_ != 0) {
        want = want >= kJumpBytes ? capacity_ceiling_ : std::min(want, capacity_ceiling_);
        want = std::max(want, n);
    }
    return want;
}

// After each batch or part, never inside one: the rows of a batch were written whole, and a check a
// row would cost the path #227 and #251 made fast (#257). Text passes the ceiling once it and the
// terminator are more than the session may be sent; a frame, once it and the end mark and checksum
// are - and it is measured each time the text has passed a megabyte and been compressed onto it, so
// the rows within it are the ones compressed by then.
void QueryResponseBuilder::measure(uint64_t rows) {
    rows_taken_ += rows;
    if (frame_) {
        if (used_ >= kSpillBytes) spill();
        if (ceiling_.bytes != 0 && frame_->size() + Lz4FrameWriter::kEndBytes > ceiling_.bytes) {
            full_ = true;
            OB_LOG_DEBUG("formatter", "row answer passed its ceiling of %zu bytes after %llu row(s): a "
                         "frame of %zu from %llu byte(s) of text", ceiling_.bytes,
                         static_cast<unsigned long long>(rows_taken_), frame_->size(),
                         static_cast<unsigned long long>(text_bytes_));
            return;
        }
        if (used_ == 0) rows_within_ = rows_taken_;
        return;
    }
    if (ceiling_.bytes != 0 && used_ + 1 > ceiling_.bytes) {
        full_ = true;
        OB_LOG_DEBUG("formatter", "row answer passed its ceiling of %zu bytes after %llu row(s): %zu "
                     "byte(s) of text", ceiling_.bytes, static_cast<unsigned long long>(rows_taken_),
                     used_);
        return;
    }
    rows_within_ = rows_taken_;
}

void QueryResponseBuilder::spill() {
    frame_->add(std::string_view(out_.data(), used_));
    text_bytes_ += used_;
    used_ = 0;
}

size_t QueryResponseBuilder::bytes_built() const {
    return frame_ ? frame_->size() : used_;
}

// From what the rows so far took: text a row, or frame a row compressed. An estimate for handing out
// parts, never a decision - the ceiling is measured on the bytes themselves.
uint64_t QueryResponseBuilder::rows_room() const {
    if (ceiling_.bytes == 0) return UINT64_MAX;
    if (full_) return 0;
    if (frame_ && rows_within_ > 0) {
        const size_t frame = frame_->size() + Lz4FrameWriter::kEndBytes;
        if (frame >= ceiling_.bytes) return 0;
        const uint64_t per_row = std::max<uint64_t>(1, frame / rows_within_);
        const uint64_t room = (ceiling_.bytes - frame) / per_row;
        const uint64_t staged = rows_taken_ - rows_within_;   // taken, not compressed yet
        return room > staged ? room - staged : 0;
    }
    if (!frame_ && rows_taken_ > 0) {
        if (used_ + 1 >= ceiling_.bytes) return 0;
        const uint64_t per_row = std::max<uint64_t>(1, used_ / rows_taken_);
        return (ceiling_.bytes - used_ - 1) / per_row;
    }
    // No row measured yet - the scan's first parts are handed out before any is folded: at the
    // widest row the query's columns can write, which no row is wider than. The shape is filled
    // before the scan begins.
    const uint64_t widest = shape_.columns == all_query_columns() ? kMaxQueryRowBytes
                                                                    : max_row_bytes(shape_.columns);
    return ceiling_.bytes / std::max<uint64_t>(1, widest);
}

void QueryResponseBuilder::add(const QueryResult& r) {
    if (!started_) start(r);
    if (buckets_) {
        add_bucket(r);
        return;
    }
    if (aggregate_) return;   // the one aggregate result is the whole answer
    if (all_seven_) {
        // The canonical seven unrolled, as format_query_response() writes them and for the reasons
        // given there - but into the reply itself rather than into a local array appended after.
        // The append was a call to `memcpy` a row, and answering the comparative benchmark's
        // time-range query 31% of the server's samples were in it (#227).
        room_for_a_row();
        char* const reply = out_.data();
        used_ = static_cast<size_t>(put_seven_repeating(reply + used_, r, repeats_) - reply);
    } else if (!shape_.columns.empty()) {
        add_narrow(r);
    }
}

// Out of line for the reason format_narrow_rows() is: inlined beside the seven-column path, it would
// take `to_chars` out of that path's inlining.
[[gnu::noinline]] void QueryResponseBuilder::add_narrow(const QueryResult& r) {
    room_for_a_row();
    const auto& columns = shape_.columns;
    char* const reply = out_.data();
    char* const end   = reply + out_.size();
    char* p = reply + used_;
    const size_t last = columns.size() - 1;
    for (size_t i = 0; i < columns.size(); ++i) {
        p = put_column(p, end, r, columns[i], i == last ? '\n' : '\t');
    }
    used_ = static_cast<size_t>(p - reply);
}

// Out of line for the reason format_narrow_rows() is: inlined beside the seven-column path, it would
// take `to_chars` out of that path's inlining.
[[gnu::noinline]] static char* write_narrow_rows(char* p, char* end, const RowBatch& b, size_t n,
                                                 const std::vector<QueryColumn>& columns) {
    const size_t last = columns.size() - 1;
    // Over a span taken once: a store through `p` may alias anything, so `b.rows[k]` would load the
    // span's pointer again for every row, where this keeps it (stage 1's loop, three instructions a
    // row fewer on ARM).
    for (const uint32_t i : b.rows.first(n)) {
        for (size_t c = 0; c < columns.size(); ++c) {
            p = put_column(p, end, b, i, columns[c], c == last ? '\n' : '\t');
        }
    }
    return p;
}

// The seven with each field's room checked, for a buffer without the room of a batch's widest rows,
// which none of a reply's writers hands over (#251): out of line, so that the loop below stays the
// size of its fields.
[[gnu::noinline]] static char* write_seven_rows_checked(char* p, char* end, const RowBatch& b, size_t n) {
    for (const uint32_t i : b.rows.first(n)) p = put_seven(p, end, b, i);
    return p;
}

// A function a batch, out of line, so that the row's writer has this one caller and is inlined into
// its loop. Called a row at a time from two writers - a reply's and a part's (#246, stage 2) - it was
// kept out of line (GCC 15.2, -O3): a call a row of every `SELECT *` answer, where stage 1's one
// caller had it inlined.
//
// The room is checked once for the batch, against `n` of the widest rows and the word a field stores
// past its last digit, and the rows are then written with no check a field (#251): a check a field
// is a branch a field, and with the fallback it guards inlined beside each, a loop GCC no longer
// inlined the digits' writer into.
template <bool ReusePrices>
[[gnu::noinline]] static char* write_seven_rows(char* p, char* end, const RowBatch& b, size_t n,
                                                RowRepeats& rr) {
    if (end - p < static_cast<std::ptrdiff_t>(n * kMaxQueryRowBytes + decimal_text::kWriteRoom)) {
        return write_seven_rows_checked(p, end, b, n);
    }
    uint64_t prefix = 0;  // A 9-16 digit price has a nonzero leading group.
    uint64_t prefix_text = 0;
    size_t prefix_length = 0;
    size_t prefix_hits = 0;
    // Levels of an update repeat its time and sequence number (#291).
    for (const uint32_t i : b.rows.first(n)) {
        p = put_repeating(p, b.ts[i], '\t', rr.ts);

        // Nearby prices often share every digit above the last eight (#295).
        // Keep only this batch's last eligible prefix. Negative prices convert
        // above the range and follow the signed writer as before.
        namespace digits = decimal_text::detail;
        const auto price = static_cast<uint64_t>(b.price[i]);
        if (ReusePrices && price >= digits::k1e8 && price < digits::k1e16) {
            const uint64_t high = price / digits::k1e8;
            if (high == prefix) {
                std::memcpy(p, &prefix_text, sizeof prefix_text);
                p += prefix_length;
                ++prefix_hits;
            } else {
                char* const start = p;
                p = digits::put_leading(p, digits::eight_digits(static_cast<uint32_t>(high)));
                std::memcpy(&prefix_text, start, sizeof prefix_text);
                prefix_length = static_cast<size_t>(p - start);
                prefix = high;
            }
            // The eight trailing digits overwrite any spare bytes in the prefix word.
            const auto low = static_cast<uint32_t>(price - high * digits::k1e8);
            p = digits::put_eight(p, digits::eight_digits(low));
            *p++ = '\t';
        } else {
            p = decimal_text::put_in_room(p, b.price[i], '\t');
        }
        p = decimal_text::put_in_room(p, b.qty[i], '\t');
        p = decimal_text::put_in_room(p, b.cnt[i], '\t');
        p = decimal_text::put_in_room(p, b.side[i], '\t');
        p = decimal_text::put_in_room(p, b.level[i], '\t');
        p = put_repeating(p, static_cast<uint64_t>(b.seq[i]), '\n', rr.seq);
    }
    OB_LOG_DEBUG("formatter", "seven-column batch rows=%zu price_prefix_hits=%zu", n, prefix_hits);
    return p;
}

/// The first `n` rows of a batch as a reply's rows, from `p`, which has room for `n` of the widest
/// row the shape can write: the seven unrolled, or a narrowed list, each out of line. The one writer
/// of a batch's rows, so a reply built from batches and one built from parts cannot differ.
static char* write_rows(char* p, char* end, const RowBatch& b, size_t n, bool all_seven,
                        const std::vector<QueryColumn>& columns, RowRepeats& rr) {
    if (all_seven) {
        // A per-row guess costs more than writing the digits when hits are irregular (#295).
        // Sample only the selected rows, respecting the part's LIMIT. The sample chooses a
        // loop, never a value. Both writers still format every row in the same order.
        constexpr size_t pairs = 32;
        constexpr unsigned min_matches = 22;
        if constexpr (std::endian::native == std::endian::little) {
            if (n > pairs) {
                constexpr uint64_t group = decimal_text::detail::k1e8;
                uint64_t previous = static_cast<uint64_t>(b.price[b.rows[0]]) / group;
                unsigned matches = 0;
                for (size_t j = 1; j <= pairs; ++j) {
                    const uint64_t high = static_cast<uint64_t>(b.price[b.rows[j]]) / group;
                    // Zero, negative and 17+ digit prices cannot supply a cached prefix.
                    matches += static_cast<unsigned>(high == previous) &
                               static_cast<unsigned>(high >= 1 && high < group);
                    previous = high;
                }
                if (matches >= min_matches) return write_seven_rows<true>(p, end, b, n, rr);
            }
        }
        return write_seven_rows<false>(p, end, b, n, rr);
    } else if (!columns.empty()) {
        p = write_narrow_rows(p, end, b, n, columns);
    }
    return p;
}

void QueryResponseBuilder::add_rows(const RowBatch& b) {
    if (b.rows.empty() || full_) return;
    if (!started_) start_rows();
    // Room for the whole batch at once, at the widest row this shape can write, and for the word
    // put_field() stores past a row's last digit (#251), grown to what the batch needs within the
    // reply's capacity and by doubling the capacity past it (#253); finish() cuts off what the rows
    // did not use.
    const size_t need = b.rows.size() * row_bytes_ + decimal_text::kWriteRoom;
    if (out_.size() - used_ < need) grow_to(used_ + need);
    char* const reply = out_.data();
    char* const end   = reply + out_.size();
    used_ = static_cast<size_t>(write_rows(reply + used_, end, b, b.rows.size(), all_seven_,
                                           shape_.columns, repeats_) - reply);
    measure(b.rows.size());
}

namespace {

/// A part of a row answer (#246, stage 2): one candidate's rows formatted where the candidate is
/// read, into text of its own - at most `limit` rows, as no part of an answer of `limit` rows needs
/// more - through the writer add_rows() writes through.
///
/// The text is held in chunks, each made with no zeros written and never copied as the part grows
/// (#248). A string grown by resize() copied what it held and zeroed the rest at every doubling, up
/// to some 4 MB a part of 190 000 rows: on the x86 host that was most of `price_all`'s time on the
/// pool - 15.7-16.0 ms against 8.7-9.3 with the chunks - and stretches of hundreds of microseconds
/// with no entry to the kernel a client loop woken onto the thread's CPU could run at.
class RowTextPart final : public ScanPart {
public:
    /// `budget`, when not 0, is the most text the part is worth formatting (#257): the ceiling of
    /// an answer in text, which a part past it passes whatever came before it - so the part stops
    /// there, and its fold refuses the answer, rather than format a candidate of millions of rows.
    RowTextPart(const QueryShape& shape, uint64_t limit, size_t row_bytes, size_t budget)
        : columns_(shape.columns), limit_(limit), all_seven_(shape.columns == all_query_columns()),
          row_bytes_(row_bytes), budget_(budget) {}

    BatchVerdict take(const RowBatch& b) override {
        const auto n = static_cast<size_t>(std::min<uint64_t>(b.rows.size(), limit_ - rows_));
        if (n > 0) {
            // Room for the whole batch at the widest row this shape can write, in one chunk: a row
            // never spans two. And for the word put_field() stores past a row's last digit (#251).
            const size_t need = n * row_bytes_ + decimal_text::kWriteRoom;
            if (chunks_.empty() || chunks_.back().cap - chunks_.back().used < need) {
                const size_t cap = std::max(kChunkBytes, need);
                chunks_.push_back(Chunk{std::make_unique_for_overwrite<char[]>(cap), cap, 0});
            }
            Chunk& c = chunks_.back();
            char* const base = c.bytes.get();
            const size_t before = c.used;
            c.used = static_cast<size_t>(
                write_rows(base + c.used, base + c.cap, b, n, all_seven_, columns_, repeats_) - base);
            bytes_ += c.used - before;
        }
        rows_ += n;
        if (rows_ == limit_) return {true, n == 0 ? 0 : n - 1};
        if (budget_ != 0 && bytes_ > budget_) return {true, n == 0 ? 0 : n - 1};
        return {};
    }
    uint64_t rows() const override { return rows_; }

    /// The bytes its first `n` rows take: what append_to() appends for them (#257).
    size_t bytes(uint64_t n) const {
        size_t total = 0;
        for (const Chunk& c : chunks_) {
            if (n >= rows_) {
                total += c.used;
                continue;
            }
            const char* const begin = c.bytes.get();
            const char* p = begin;
            const char* const end = begin + c.used;
            for (; n > 0 && p < end; --n) {
                p = static_cast<const char*>(std::memchr(p, '\n', static_cast<size_t>(end - p))) + 1;
            }
            total += static_cast<size_t>(p - begin);
            if (n == 0) return total;
        }
        return total;
    }

    /// Its first `n` rows appended to `out`: through the end of the `n`-th, every row being one line.
    void append_to(std::string& out, uint64_t n) const {
        for (const Chunk& c : chunks_) {
            const char* const begin = c.bytes.get();
            if (n >= rows_) {
                out.append(begin, c.used);
                continue;
            }
            const char* p = begin;
            const char* const end = begin + c.used;
            for (; n > 0 && p < end; --n) {
                p = static_cast<const char*>(std::memchr(p, '\n', static_cast<size_t>(end - p))) + 1;
            }
            out.append(begin, static_cast<size_t>(p - begin));
            if (n == 0) return;
        }
    }

private:
    static constexpr size_t kChunkBytes = 256 * 1024;
    struct Chunk {
        std::unique_ptr<char[]> bytes;
        size_t cap;
        size_t used;
    };

    std::vector<QueryColumn> columns_;
    uint64_t limit_;
    bool all_seven_;
    size_t row_bytes_;
    size_t budget_;
    size_t bytes_{0};
    std::vector<Chunk> chunks_;
    uint64_t rows_{0};
    RowRepeats repeats_{};   ///< the time and sequence number this part's last row wrote (#291)
};

}  // namespace

std::unique_ptr<ScanPart> QueryResponseBuilder::part(uint64_t limit) {
    // Made on whichever thread reads the candidate: it reads the shape, which the engine filled
    // before the scan began and nothing changes during it, and writes nothing of the builder's.
    const bool seven = shape_.columns == all_query_columns();
    // In text, a part past the ceiling is past it whatever came before; in LZ4 it may still compress
    // under it, so a part of a framed answer is formatted whole, as before (#257).
    return std::make_unique<RowTextPart>(shape_, limit,
                                         seven ? kMaxQueryRowBytes : max_row_bytes(shape_.columns),
                                         ceiling_.lz4 ? 0 : ceiling_.bytes);
}

void QueryResponseBuilder::add_part(ScanPart& p, uint64_t n) {
    auto& part = static_cast<RowTextPart&>(p);
    if (n == 0 || full_) return;
    if (!started_) start_rows();
    if (ceiling_.bytes != 0 && !frame_) {
        // A part knows its bytes before they are copied (#257): one that would take the text past
        // the ceiling is not copied, and the room for one that fits is asked for within it.
        const size_t adds = part.bytes(n);
        if (used_ + adds + 1 > ceiling_.bytes) {
            full_ = true;
            OB_LOG_DEBUG("formatter", "row answer passed its ceiling of %zu bytes at a part of %llu "
                         "row(s) and %zu byte(s), after %llu row(s) and %zu byte(s)", ceiling_.bytes,
                         static_cast<unsigned long long>(n), adds,
                         static_cast<unsigned long long>(rows_taken_), used_);
            return;
        }
        if (used_ + adds > out_.capacity()) out_.reserve(capacity_for(used_ + adds));
    }
    // Appended rather than copied into room made ahead, which a resize fills with zeros first: the
    // copy is the one pass over the bytes this reply makes.
    out_.resize(used_);
    part.append_to(out_, n);
    used_ = out_.size();
    measure(n);
}

std::string QueryResponseBuilder::finish() {
    if (aggregate_) return format_agg_response(aggregates_);
    // A bucket query with no bucket answers its header and nothing else (#44, requirement 2.2).
    if (!started_ && shape_.is_buckets) start_buckets();
    if (!started_) return format_query_response({}, shape_.columns);
    if (rows_) out_.resize(used_);   // the room ahead of a row nobody wrote
    out_ += '\n';   // empty line terminator
    if (frame_) {
        // The rest of the text onto the frame, and the frame closed: what the session sends (#257).
        frame_->add(out_);
        text_bytes_ += out_.size();
        return frame_->end();
    }
    return std::move(out_);
}

std::string QueryResponseBuilder::give_back_room() {
    if (started_ || frame_) {
        OB_LOG_WARN("formatter", "a reply's room asked back after its first result: none given, the reply "
                    "keeps it (#293)");
        return {};
    }
    out_.clear();
    OB_LOG_DEBUG("formatter", "a reply's room of %zu byte(s) given back before its first result (#293)",
                 out_.capacity());
    return std::move(out_);
}

// ── format_agg_response ───────────────────────────────────────────────────────

std::string format_agg_response(const std::vector<AggValue>& values) {
    std::string out;
    out.reserve(64 + values.size() * 48);

    out += "OK\n";
    out += kAggHeader;
    out += '\n';

    for (const auto& v : values) {
        out += v.name;
        out += '\t';
        // NULL rather than 0: a client that reads 0 here believes a number the
        // engine never computed. One that chokes on NULL at least knows.
        if (v.empty) {
            out += "NULL";
        } else {
            out += std::to_string(v.value);
        }
        out += '\t';
        out += std::to_string(v.scale);
        out += '\n';
    }

    out += '\n'; // empty line terminator, same contract as a row response
    return out;
}

// ── format_error ──────────────────────────────────────────────────────────────

// ── format_push ───────────────────────────────────────────────────────────────

// The subscription's id and then the row as a reply's row is written, through put_seven(): the
// bytes eight `std::to_string`s wrote, which a test holds it to, without a string for each (#251).
std::string format_push(uint64_t subscription_id, const QueryResult& row) {
    static constexpr std::string_view kPush = "PUSH ";
    char line[kPush.size() + 21 + kMaxQueryRowBytes + decimal_text::kWriteRoom];
    std::memcpy(line, kPush.data(), kPush.size());
    char* p = put_field(line + kPush.size(), std::end(line), subscription_id, '\t');
    p = put_seven(p, std::end(line), row);
    return std::string(line, p);
}

static_assert(kPushHeadRoom >= 5 + 21 + decimal_text::kWriteRoom, "room for PUSH, an id and its tab");
static_assert(kPushRowRoom >= kMaxQueryRowBytes + decimal_text::kWriteRoom, "room for a row's line");

char* format_push_head(char* out, char* end, uint64_t subscription_id) {
    std::memcpy(out, "PUSH ", 5);
    return put_field(out + 5, end, subscription_id, '\t');
}

char* format_push_row(char* out, char* end, const SnapshotRow& row) {
    // Through the QueryResult notify_subscribers() builds for a row callback, and format_push()'s
    // put_seven(): the bytes of a pushed row cannot differ between the two paths.
    QueryResult r{};
    r.timestamp_ns    = row.timestamp_ns;
    r.sequence_number = row.sequence_number;
    r.price           = row.price;
    r.quantity        = row.quantity;
    r.order_count     = row.order_count;
    r.side            = row.side;
    r.level           = row.level_index;
    return put_seven(out, end, r);
}

std::string format_error(std::string_view message) {
    std::string out;
    out.reserve(5 + message.size());
    out += "ERR ";
    out += message;
    out += '\n';
    return out;
}

// ── format_ok ─────────────────────────────────────────────────────────────────

std::string format_ok() {
    return "OK\n\n";
}

// ── format_pong ───────────────────────────────────────────────────────────────

std::string format_pong() {
    return "PONG\n";
}

// ── format_status ─────────────────────────────────────────────────────────────

std::string format_status(const ServerStats& stats, std::string_view identity, std::string_view role) {
    std::string out;
    out += "OK\n";
    out += kStatusHeader;
    out += '\n';
    out += std::to_string(stats.active_sessions.load(std::memory_order_relaxed));
    out += '\t';
    out += std::to_string(stats.total_queries.load(std::memory_order_relaxed));
    out += '\t';
    out += std::to_string(stats.total_inserts.load(std::memory_order_relaxed));
    out += '\t';
    out += std::to_string(stats.engine_metrics.pending_rows);
    out += '\t';
    out += std::to_string(stats.engine_metrics.wal_file_index);
    out += '\t';
    out += std::to_string(stats.engine_metrics.segment_count);
    out += '\t';
    out += std::to_string(stats.engine_metrics.symbol_count);
    out += '\n';

    // What this build can do, by name (#105). Unconditional and always in the same place, for the
    // same reason the replica count below is unconditional: a consumer that cannot tell "none of
    // them" from "the field is missing" is a consumer that has to guess, and here the guess decides
    // whether a client sends an event time or refuses to.
    out += "capabilities: ";
    for (size_t i = 0; i < std::size(kCapabilities); ++i) {
        if (i) out += ',';
        out += kCapabilities[i];
    }
    out += '\n';

    // Replication info (primary mode): per-replica lag.
    //
    // The count is unconditional. Emitting it only when replicas exist means a
    // monitoring consumer cannot tell "zero replicas" from "field missing", which is
    // the difference between a healthy standalone node and a parser that broke.
    out += "replicas: ";
    out += std::to_string(stats.replicas.size());
    out += '\n';
    if (!stats.replicas.empty()) {
        for (size_t i = 0; i < stats.replicas.size(); ++i) {
            const auto& r = stats.replicas[i];
            out += "replica[";
            out += std::to_string(i);
            out += "]: ";
            out += r.address;
            out += " file=";
            out += std::to_string(r.confirmed_file);
            out += " offset=";
            out += std::to_string(r.confirmed_offset);
            out += " lag=";
            // `unknown` rather than a number, because zero is a real answer here: a replica that
            // is caught up is zero bytes behind. Printing zero for "cannot be measured" is the
            // defect #123 was, said a second way — and this case means something worse than a
            // large lag, since a WAL file the replica still needs is gone.
            if (r.lag_known) {
                out += std::to_string(r.lag_bytes);
            } else {
                out += "unknown";
            }
            out += '\n';
        }
    }

    // Replication info (replica mode): local replay offset, connection status
    if (stats.is_replica) {
        out += "replication: connected=";
        out += (stats.repl_connected ? "yes" : "no");
        out += " file=";
        out += std::to_string(stats.repl_confirmed_file);
        out += " offset=";
        out += std::to_string(stats.repl_confirmed_offset);
        out += " replayed=";
        out += std::to_string(stats.repl_records_replayed);
        out += '\n';
    }

    // Joining a stream (#215): this node does not stand for election while the line is here.
    if (stats.joining) {
        out += "joining: stream=";
        out += std::to_string(stats.joining_stream_id);
        out += " reason=";
        out += stats.joining_reason;
        out += " since_ns=";
        out += std::to_string(stats.joining_since_ns);
        out += '\n';
    }

    // Snapshot bootstrap progress (replica)
    if (stats.bootstrapping) {
        out += "snapshot: bootstrapping bytes_received=";
        out += std::to_string(stats.snapshot_bytes_received);
        out += " bytes_total=";
        out += std::to_string(stats.snapshot_bytes_total);
        out += '\n';
    }

    // Snapshot transfer active (primary)
    if (stats.snapshot_active) {
        out += "snapshot: transfer_active\n";
    }

    // Failover state
    {
        out += "role: ";
        switch (stats.node_role) {
        case 1:  out += "primary"; break;
        case 2:  out += "replica"; break;
        default: out += "standalone"; break;
        }
        out += '\n';
        out += "epoch: ";
        out += std::to_string(stats.current_epoch);
        out += '\n';
        if (!stats.primary_address.empty()) {
            out += "primary_address: ";
            out += stats.primary_address;
            out += '\n';
        }
        if (stats.lease_ttl_remaining > 0) {
            out += "lease_ttl_remaining: ";
            out += std::to_string(stats.lease_ttl_remaining);
            out += '\n';
        }
    }

    // Compression metrics
    if (stats.compress_bytes_in > 0 || stats.compress_bytes_out > 0) {
        out += "compress_bytes_in: ";
        out += std::to_string(stats.compress_bytes_in);
        out += '\n';
        out += "compress_bytes_out: ";
        out += std::to_string(stats.compress_bytes_out);
        out += '\n';
    }

    // TTL / data retention metrics
    out += "ttl_hours: ";
    out += std::to_string(stats.ttl_hours);
    out += '\n';
    out += "ttl_segments_deleted: ";
    out += std::to_string(stats.ttl_segments_deleted);
    out += '\n';
    out += "ttl_bytes_reclaimed: ";
    out += std::to_string(stats.ttl_bytes_reclaimed);
    out += '\n';

    // The build this node is running, which nothing could be asked before #90: not this command,
    // not `--print-config`, not `/metrics`. A key/value line rather than a column, so no client
    // parsing the tab-separated table above has to change.
    out += "version: ";
    out += version();
    out += '\n';

    // Who is asking (#30). A dash when client authentication is disabled, which is a different
    // statement from an empty value: it says the server is not authenticating anyone.
    out += "identity: ";
    out += identity.empty() ? std::string_view{"-"} : identity;
    out += '\n';
    // What it may run (#31), beside who it is; absent where nobody authenticated.
    if (!role.empty()) {
        out += "role: ";
        out += role;
        out += '\n';
    }

    // Flush integrity
    out += "segment_merge_refused: ";
    out += std::to_string(stats.segment_merge_refused);
    out += '\n';

    // Sharding metrics (only when shard_id is non-empty)
    if (!stats.shard_id.empty()) {
        out += "shard_id: ";
        out += stats.shard_id;
        out += '\n';
        out += "shard_status: ";
        out += stats.shard_status;
        out += '\n';
        out += "shard_symbols_count: ";
        out += std::to_string(stats.shard_symbols_count);
        out += '\n';
        out += "shard_map_version: ";
        out += std::to_string(stats.shard_map_version);
        out += '\n';

        // Migration metrics (when migration is in progress)
        if (stats.migration_in_progress) {
            out += "migration_in_progress: 1\n";
            // Absent for a session that reaches listed symbols alone (#31): the symbol moving may
            // be one it does not.
            if (!stats.migration_symbol.empty()) {
                out += "migration_symbol: ";
                out += stats.migration_symbol;
                out += '\n';
            }
            out += "migration_target_shard: ";
            out += stats.migration_target_shard;
            out += '\n';
            out += "migration_progress_pct: ";
            out += std::to_string(stats.migration_progress_pct);
            out += '\n';
        }

        out += "shard_routing_errors: ";
        out += std::to_string(stats.shard_routing_errors);
        out += '\n';
    }

    // Multi-master metrics (only when node_role == MULTI_MASTER, i.e. mm_node_role == 3)
    if (stats.mm_node_role == 3) {
        out += "[multi_master]\n";
        out += "node_id: ";
        out += std::to_string(stats.mm_node_id);
        out += '\n';
        out += "peer_count: ";
        out += std::to_string(stats.mm_peer_count);
        out += '\n';
        out += "connected_peers: ";
        out += std::to_string(stats.mm_connected_peers);
        out += '\n';
        out += "mm_conflicts_total: ";
        out += std::to_string(stats.mm_conflicts_total);
        out += '\n';
        out += "anti_entropy_runs: ";
        out += std::to_string(stats.mm_anti_entropy_runs);
        out += '\n';
        out += "anti_entropy_repairs: ";
        out += std::to_string(stats.mm_anti_entropy_repairs);
        out += '\n';
        out += "hlc_physical_ns: ";
        out += std::to_string(stats.mm_hlc_physical_ns);
        out += '\n';
        out += "hlc_logical: ";
        out += std::to_string(stats.mm_hlc_logical);
        out += '\n';
        out += "hlc_drift_ns: ";
        out += std::to_string(stats.mm_hlc_drift_ns);
        out += '\n';
        // `replication_lag_peer_<id>` used to be printed here, and it was not a lag: it was this
        // node's own WAL offset minus a byte position in the peer's **own** WAL, recorded once at
        // handshake and never updated. On a mesh converged by row content it therefore equalled
        // this node's WAL size to the byte, which is to say the engine reported a peer holding
        // every row as sitting at byte zero (#118).
        //
        // Removed rather than re-pointed at the honest number. The honest number is in **records**
        // and comes from a different mechanism at a different freshness, so keeping the field name
        // and changing what it means would leave every existing reader parsing the same line and
        // silently changing subject. `ob_mm_replication_lag_records` is the replacement and it is
        // a metric, because a number an operator has to read by hand cannot be alerted on (#94).
    }

    out += '\n'; // empty line terminator
    return out;
}

// ── parse_response ────────────────────────────────────────────────────────────

ParsedResponse parse_response(std::string_view response) {
    ParsedResponse parsed{};
    parsed.is_error = false;

    if (response.empty()) return parsed;

    // Error response: "ERR <message>\n"
    if (response.size() >= 4 && response.substr(0, 4) == "ERR ") {
        parsed.is_error = true;
        auto msg = response.substr(4);
        // Strip trailing newline
        if (!msg.empty() && msg.back() == '\n') {
            msg.remove_suffix(1);
        }
        parsed.error_message = std::string(msg);
        return parsed;
    }

    // PONG response: "PONG\n"
    if (response.size() >= 4 && response.substr(0, 4) == "PONG") {
        // No headers, no rows — just a pong
        return parsed;
    }

    // OK response: "OK\n..." — parse TSV header and data rows
    if (response.size() >= 3 && response.substr(0, 3) == "OK\n") {
        auto body = response.substr(3);

        // Split body into lines
        auto lines = split(body, '\n');

        // First non-empty line is the header
        size_t idx = 0;

        // Find header line
        while (idx < lines.size() && lines[idx].empty()) ++idx;
        if (idx >= lines.size()) return parsed;

        // Parse header columns (tab-separated)
        auto header_line = lines[idx];
        parsed.header_columns = [&]() {
            auto cols = split(header_line, '\t');
            std::vector<std::string> result;
            result.reserve(cols.size());
            for (auto c : cols) result.emplace_back(c);
            return result;
        }();
        ++idx;

        // Parse data rows until empty line or end
        for (; idx < lines.size(); ++idx) {
            if (lines[idx].empty()) break; // terminator
            auto cells = split(lines[idx], '\t');
            std::vector<std::string> row;
            row.reserve(cells.size());
            for (auto c : cells) row.emplace_back(c);
            parsed.rows.push_back(std::move(row));
        }

        return parsed;
    }

    return parsed;
}

} // namespace ob
