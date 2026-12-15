#pragma once

#include "orderbook/query_columns.hpp"
#include "orderbook/query_engine.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace ob {

// ── Server statistics (thread-safe) ───────────────────────────────────────────

struct ServerStats {
    std::atomic<uint64_t> total_queries{0};
    std::atomic<uint64_t> total_inserts{0};
    std::atomic<int>      active_sessions{0};

    // Engine-level metrics (populated on STATUS request).
    struct EngineMetrics {
        size_t pending_rows{0};
        size_t wal_file_index{0};
        size_t segment_count{0};
        size_t symbol_count{0};
    };
    EngineMetrics engine_metrics;

    // Replication metrics (populated from Engine::Stats on STATUS request)
    struct ReplicaMetrics {
        std::string address;
        uint32_t    confirmed_file;
        size_t      confirmed_offset;
        /// Valid only when `lag_known`; see the note on `Engine::Stats::ReplicaMetrics`.
        uint64_t    lag_bytes;
        bool        lag_known;
    };
    std::vector<ReplicaMetrics> replicas;

    bool     is_replica{false};
    uint32_t repl_confirmed_file{0};
    size_t   repl_confirmed_offset{0};
    uint64_t repl_records_replayed{0};
    bool     repl_connected{false};

    // Joining a stream (#215): the store was replaced to follow it, and the primary has not said
    // the catch-up ended. Printed as one STATUS line while it lasts.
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
    uint8_t  node_role{0};            // NodeRole enum value
    uint64_t current_epoch{0};
    std::string primary_address;
    int64_t  lease_ttl_remaining{0};

    // Compression metrics
    uint64_t compress_bytes_in{0};    // total pre-compression bytes
    uint64_t compress_bytes_out{0};   // total post-compression bytes

    // TTL / data retention metrics
    uint64_t ttl_hours{0};              // configured TTL (0 = disabled)
    uint64_t ttl_segments_deleted{0};   // cumulative segments deleted
    uint64_t ttl_bytes_reclaimed{0};    // cumulative bytes reclaimed

    // Flush integrity: segments refused because their directory was already in the
    // index. Anything but 0 means two flush paths raced.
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
    uint8_t     mm_node_role{0};          // NodeRole enum value (3 = MULTI_MASTER)
    uint16_t    mm_node_id{0};
    size_t      mm_peer_count{0};
    size_t      mm_connected_peers{0};
    uint64_t    mm_conflicts_total{0};
    uint64_t    mm_anti_entropy_runs{0};
    uint64_t    mm_anti_entropy_repairs{0};
    uint64_t    mm_hlc_physical_ns{0};
    uint16_t    mm_hlc_logical{0};
    int64_t     mm_hlc_drift_ns{0};
};

// ── Parsed response (for round-trip testing) ──────────────────────────────────

struct ParsedResponse {
    bool        is_error;
    std::string error_message;
    std::vector<std::string>              header_columns;
    std::vector<std::vector<std::string>> rows;
};

// ── Formatting functions ──────────────────────────────────────────────────────

/// Format a successful query result as TSV with headers.
/// Returns "OK\n<header>\n<row1>\n...<rowN>\n\n"
///
/// `columns` names what to emit and in what order, which is what the query asked for: a repeated
/// column is emitted twice and `SELECT quantity, price` answers in that order. Pass
/// `all_query_columns()` for `SELECT *`.
///
/// **Required rather than defaulted.** A default would let a caller not decide, and the value it
/// would have to default to - all seven - is the wrong answer for every narrowed query, returned
/// without complaint. There is one caller in the server and it has the list from the parser.
///
/// Row scans only. An aggregate result does not fit this shape — it has no price,
/// quantity or level — and passing one here is what made every aggregate query
/// answer a network client with a row of zeros. Use format_agg_response().
std::string format_query_response(const std::vector<QueryResult>& rows,
                                  const std::vector<QueryColumn>& columns);

class Lz4FrameWriter;

/// What a session may be sent, which a row answer is measured against while it is built (#257).
struct AnswerCeiling {
    /// The most bytes a session may have queued, and so the largest answer it can be sent; 0 is no
    /// ceiling, as for a caller that sends nothing.
    size_t bytes = 0;
    /// The session frames its answers in LZ4, and the frame is what has to fit.
    bool lz4 = false;
};

/// The text of the value a field of a reply's rows wrote last (#291): a row that repeats it - every row of
/// a book, the levels of one update - copies these bytes rather than writing the value's digits again.
/// `length` 0 is nothing written yet. The bytes past `length` are whatever the writer left there: copied
/// with the text and written over by the next field, as a field's word stores past its last digit are (#251).
struct RepeatedText {
    uint64_t value  = 0;
    uint32_t length = 0;
    char     text[24];
};

/// A reply's row fields that repeat from row to row (#291): an update's time and sequence number, which
/// each of its levels carries, and a book's, which each of its rows does.
struct RowRepeats {
    RepeatedText ts;
    RepeatedText seq;
};

/// A row scan's reply built as the engine hands the rows over, rather than from a vector of them
/// (#49 step 3). The server collected every row of a `SELECT` before it formatted one - 64 bytes a
/// row, copied again each time the vector grew - and measured on a server whose heap turned over,
/// that collection took three quarters of its page faults. The bytes are format_query_response()'s,
/// and a test holds the two to each other; a first result that carries aggregates makes the reply
/// format_agg_response()'s, the choice the server made by looking at the first row it collected.
///
/// `shape` is read at the first result and at finish(): the engine fills a query's shape before it
/// hands over a row - a test in `test_query_engine.cpp` holds it to that - and the reply's header is
/// written from it then.
class QueryResponseBuilder : public RowAnswer {
public:
    explicit QueryResponseBuilder(const QueryShape& shape);
    /// The same, writing the reply in `room` - emptied, its capacity kept: the session's send buffer
    /// from `Session::lend_room()`, which finish()'s string, handed back by `Session::take_answer()`,
    /// returns to it (#253). A session's next large answer is written where its last one was, not
    /// grown again by doubling, each growth a copy of what was written.
    QueryResponseBuilder(const QueryShape& shape, std::string room);
    /// The same, measured against `ceiling` as it is built (#257). A row answer that passes it is
    /// full(): no more of its rows are taken, the scan stops, and the caller answers a refusal rather
    /// than finish(). On a session that frames its answers in LZ4, a row answer is an LZ4 frame from
    /// its first row: written in `room`, from its text a megabyte at a time, so that the frame is what
    /// is measured - the thing that has to fit - and the text is never held whole beside it.
    QueryResponseBuilder(const QueryShape& shape, std::string room, AnswerCeiling ceiling);
    ~QueryResponseBuilder() override;
    QueryResponseBuilder(const QueryResponseBuilder&) = delete;
    QueryResponseBuilder& operator=(const QueryResponseBuilder&) = delete;

    /// One result, formatted now: a row, or the aggregates an aggregate query hands over once.
    void add(const QueryResult& r);

    /// A row answer's rows a batch at a time (OB-12), formatted from the batch's columns straight
    /// into the reply: the bytes add() writes for the same rows, through the same field writers.
    void add_rows(const RowBatch& batch) override;

    /// One candidate's rows formatted where it is read (#246, stage 2), into a part of their own -
    /// at most `limit` of them - and the first `n` of a part copied onto the reply, in the
    /// candidates' order: the bytes add_rows() writes for the same rows.
    std::unique_ptr<ScanPart> part(uint64_t limit) override;
    void add_part(ScanPart& part, uint64_t n) override;

    /// The reply, header and terminator included; the builder is spent after it. framed(): an LZ4
    /// frame, its length in front, as a compressed session sends it.
    std::string finish();

    /// The room the builder was given, emptied, its capacity kept - for a read the engine hands back
    /// before its first result (#293), so that the answer built off the loop is written where the
    /// session's last large answer was, not in memory of its own. Empty once a result has started the
    /// reply: what is written is the reply's, and an LZ4 answer's room is its frame.
    std::string give_back_room();

    /// Whether a row answer has passed its ceiling (#257).
    bool full() const override { return full_; }
    /// The rows it may still take, at the bytes a row its rows have taken so far (#257).
    uint64_t rows_room() const override;
    /// The rows of the answer known to fit within the ceiling: those before the batch or the part
    /// that passed it - in LZ4, those in the frame the last time it was measured.
    uint64_t rows_within() const { return rows_within_; }
    /// The rows taken into the answer so far, and its bytes built so far: text, or the frame.
    uint64_t rows_taken() const { return rows_taken_; }
    size_t bytes_built() const;
    /// Whether finish() hands over an LZ4 frame rather than text, and the text that frame holds.
    bool framed() const { return frame_ != nullptr; }
    uint64_t text_bytes() const { return text_bytes_; }

    /// Text written before it is compressed onto an LZ4 answer's frame.
    static constexpr size_t kSpillBytes = 1u << 20;
    /// Under a ceiling, the capacity past which the text's next growth is to the ceiling (#257).
    static constexpr size_t kJumpBytes = 8u << 20;

private:
    void start(const QueryResult& first);
    void start_rows();
    void start_buckets();
    void room_for_a_row();
    /// The reply `n` bytes long, the room past `used_` for rows to be written in (#253).
    void grow_to(size_t n);
    /// The capacity to ask for when `n` bytes do not fit (#253, #257).
    size_t capacity_for(size_t n) const;
    /// `rows` more rows written, measured against the ceiling (#257).
    void measure(uint64_t rows);
    /// The text written so far compressed onto the frame, and the text emptied (#257).
    void spill();
    void add_narrow(const QueryResult& r);
    void add_bucket(const QueryResult& r);

    const QueryShape&     shape_;
    std::string           out_;
    std::vector<AggValue> aggregates_;
    /// A row scan's reply is written in place (#227): `out_` is sized ahead of the rows and
    /// `used_` is how much of it the reply is, so a row's digits go straight into the reply rather
    /// than into a buffer copied after them. finish() cuts `out_` to `used_`.
    size_t used_      = 0;
    size_t row_bytes_ = 0;      ///< the widest row this shape can write, its separators included
    RowRepeats repeats_{};      ///< the time and sequence number the last row wrote (#291)
    bool started_   = false;
    bool aggregate_ = false;
    bool all_seven_ = false;
    bool rows_      = false;   ///< a row scan's reply, written in place
    bool buckets_   = false;   ///< a GROUP BY answer (#44), told by the shape, not by a row
    AnswerCeiling ceiling_{};
    /// The most capacity the text asks for ahead of what it needs: the ceiling and one batch past it
    /// (#257), or 0 for no such bound.
    size_t capacity_ceiling_ = 0;
    std::unique_ptr<Lz4FrameWriter> frame_;   ///< an LZ4 session's row answer (#257)
    bool full_ = false;
    uint64_t rows_taken_  = 0;
    uint64_t rows_within_ = 0;
    uint64_t text_bytes_  = 0;   ///< text compressed onto the frame so far
};

/// The header of a `GROUP BY TIME_BUCKET(...)` answer (#44), without its line end:
///
///     bucket_ns	COUNT(*)/1	FIRST(price)/1	VWAP(price)/1000000
///
/// Each aggregate's scale follows its expression after a `/`, divide by it for the natural value:
/// the scale depends on the function alone, and the header is written before the first row. No
/// expression contains a `/`, so a client splits each name at its last one.
std::string format_bucket_header(const QueryShape& shape);

/// Format aggregate results as TSV: one row per aggregate, three columns.
///
///     OK
///     name	value	scale
///     SPREAD(*)	1000	1
///     MID_PRICE(*)	100500000000	1000000
///
/// The value column carries NULL when there was nothing to aggregate, which is not
/// the same as zero: a spread with no ask side is absent, not tight. The scale
/// column is what the value is multiplied by, so a client divides by it instead of
/// hardcoding that mid-price happens to be scaled by a million.
std::string format_agg_response(const std::vector<AggValue>& values);

/// Format one pushed subscription row.
/// Returns "PUSH <id>\t<timestamp>\t<price>\t<quantity>\t<order_count>\t<side>\t<level>\t<seq>\n"
///
/// The seven columns are the seven columns of a `SELECT` row, in the same order (#65 put the
/// sequence number last), so a client that already parses query results adds one branch on the
/// prefix rather than a second format.
///
/// `PUSH` rather than a second connection for pushed data. A separate channel would be cleaner to
/// parse and would require agreeing on the identity of two connections, which is the problem
/// `conn_id` solves internally — exposed to the client this time.
///
/// One line, complete, and that is why the subscriber queue holds formatted bytes rather than rows:
/// a partial socket write then resumes mid-line instead of mid-row, and a row is never split across
/// two framings.
std::string format_push(uint64_t subscription_id, const QueryResult& row);

/// What format_push() writes, in its two pieces (#263): "PUSH <id>\t", once a subscription and write,
/// and a row's seven columns with the line's end, once a row - the piece every subscription the row is
/// pushed to shares. Each returns the end of what it wrote into `out`, which holds kPushHeadRoom and
/// kPushRowRoom bytes respectively.
inline constexpr size_t kPushHeadRoom = 64;
inline constexpr size_t kPushRowRoom  = 160;
char* format_push_head(char* out, char* end, uint64_t subscription_id);
char* format_push_row(char* out, char* end, const SnapshotRow& row);

/// Format an error response.
/// Returns "ERR <message>\n"
std::string format_error(std::string_view message);

/// Format OK with no body.
/// Returns "OK\n\n"
std::string format_ok();

/// Format PONG response.
/// Returns "PONG\n"
std::string format_pong();

/// Format STATUS response with server statistics.
/// Render STATUS.
///
/// `identity` is the authenticated identity of the session asking, or empty when client
/// authentication is off - rendered as a key/value line rather than a column, so no client parsing
/// the tab-separated table has to change. Per-session rather than in ServerStats because that is
/// what it is: two sessions on one node answer this differently.
std::string format_status(const ServerStats& stats, std::string_view identity = {},
                          std::string_view role = {});

/// Parse a response string back into structured form (for round-trip testing).
ParsedResponse parse_response(std::string_view response);

} // namespace ob
