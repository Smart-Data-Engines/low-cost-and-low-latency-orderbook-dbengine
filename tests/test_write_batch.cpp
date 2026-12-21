// Stage 2b of using the whole machine (#155): the writes of one read are applied under one
// acquisition of the engine's lock, with their WAL records written by one write() per run.
//
// The claim that makes that safe is that nothing anyone can read differs from the same writes
// applied one call at a time: the WAL records, the numbers they carry, the answers, the book. So
// the behavioural tests here apply the same writes both ways, into two engines, and compare what
// each engine holds afterwards - read back out of the WAL and the live book rather than through a
// getter, because those are what replication, recovery and a client consume.
//
// What they cannot see is the one thing the stage changes - how many times the lock is taken -
// because one acquisition and sixty-four produce the same state. That is what the static test at
// the end of this file is for.

#include "orderbook/engine.hpp"
#include "orderbook/data_model.hpp"
#include "orderbook/types.hpp"
#include "orderbook/wal.hpp"
#include "test_ports.hpp"
#include "test_temp_dirs.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <tuple>
#include <vector>

namespace fs = std::filesystem;

namespace {

std::atomic<uint16_t> g_port{ob::test::kPortsWriteBatch};

struct TempDir {
    std::string path;
    explicit TempDir(const std::string& prefix) {
        auto p = ob::test::own_temp_dir(prefix);
        fs::create_directories(p);
        path = p.string();
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
};

/// One hour, so the background flush never moves rows while a comparison is being made.
constexpr uint64_t kNoAutoFlush = 3'600'000'000'000ULL;

/// One write: its update and the levels it points at.
struct Write {
    ob::DeltaUpdate        update{};
    std::vector<ob::Level> levels;
};

Write make_write(const char* symbol, uint8_t side, uint16_t width, uint64_t ts, uint64_t seq = 0) {
    Write w;
    std::strncpy(w.update.symbol, symbol, sizeof(w.update.symbol) - 1);
    std::strncpy(w.update.exchange, "EX", sizeof(w.update.exchange) - 1);
    w.update.sequence_number = seq;
    w.update.timestamp_ns    = ts;
    w.update.side            = side;
    w.update.n_levels        = width;
    for (uint16_t i = 0; i < width; ++i) {
        ob::Level level{};
        level.price = static_cast<int64_t>(100'000 + (side == ob::SIDE_BID ? -1 : 1) * (i + 1) * 10 +
                                           static_cast<int64_t>(ts % 7));
        level.qty   = 10 + i + ts % 5;
        level.cnt   = 1 + i % 3;
        w.levels.push_back(level);
    }
    return w;
}

/// Writes of the sizes a client sends - one level, a MINSERT's twenty, a full thousand - on three
/// symbols and both sides, and on a third symbol two writes numbered by the caller with a hole
/// between them, so the second is a GAP against its stream and the batch has to put the GAP record
/// in front of it.
std::vector<Write> mixed_writes() {
    std::vector<Write> writes;
    const uint16_t widths[] = {1, 20, 1, 1000, 3, 20, 1};
    uint64_t ts = 1'700'000'000'000'000'000ULL;
    for (int round = 0; round < 3; ++round) {
        for (const uint16_t width : widths) {
            ++ts;
            writes.push_back(make_write(round % 2 ? "BBB" : "AAA",
                                        (ts % 2) ? ob::SIDE_BID : ob::SIDE_ASK, width, ts));
        }
    }
    writes.push_back(make_write("CCC", ob::SIDE_BID, 2, ++ts, /*seq=*/5));
    writes.push_back(make_write("CCC", ob::SIDE_BID, 2, ++ts, /*seq=*/9));
    writes.push_back(make_write("AAA", ob::SIDE_BID, 1, ++ts));
    return writes;
}

std::vector<ob::ClientWrite> as_client_writes(const std::vector<Write>& writes) {
    std::vector<ob::ClientWrite> out;
    for (const Write& w : writes) out.push_back(ob::ClientWrite{&w.update, w.levels.data()});
    return out;
}

/// Every record of the WAL, in file order, as (type, sequence, time, origin, payload): the bytes a
/// replay, a replica and a catch-up read. Positions are left out on purpose - they are compared by
/// the WAL writer's own test, and here they would only restate the payload sizes.
///
/// One field is blanked, and only one: the time of a CHECKPOINT, which `close()` writes from the
/// wall clock. Two engines closed a few milliseconds apart differ there and nowhere else - the
/// first run of this test found exactly that, as record 25 of 26 - and dropping the record instead
/// would have dropped the check that both engines wrote one.
using Record = std::tuple<uint8_t, uint64_t, uint64_t, uint16_t, std::string>;

std::vector<Record> wal_records(const std::string& dir) {
    std::vector<Record> out;
    ob::WALReplayer replayer(dir);
    replayer.replay_v2([&](const ob::WALReplayContext& ctx) {
        const bool clock = ctx.header.record_type == ob::WAL_RECORD_CHECKPOINT;
        out.emplace_back(ctx.header.record_type, ctx.header.sequence_number,
                         clock ? uint64_t{0} : ctx.header.timestamp_ns, ctx.origin_node_id,
                         std::string(reinterpret_cast<const char*>(ctx.payload), ctx.payload_len));
    });
    return out;
}

/// The live book of one symbol, both sides, as the rows `BOOK` would send.
std::vector<std::string> book(ob::Engine& engine, const std::string& symbol) {
    std::vector<std::string> rows;
    const std::string err =
        engine.read_book(symbol, "EX", 2000, [&](const ob::QueryResult& r) {
            rows.push_back(std::to_string(r.side) + ":" + std::to_string(r.level) + ":" +
                           std::to_string(r.price) + ":" + std::to_string(r.quantity) + ":" +
                           std::to_string(r.order_count) + ":" +
                           std::to_string(r.sequence_number));
        });
    if (!err.empty()) rows.push_back("error: " + err);
    return rows;
}

ob::MultiMasterConfig mm_config(uint16_t node_id) {
    ob::MultiMasterConfig mm{};
    mm.enabled                   = true;
    mm.node_id                   = node_id;
    mm.replication_port          = g_port.fetch_add(1, std::memory_order_relaxed);
    mm.compress                  = false;
    mm.max_catchup_bytes         = 1 << 20;
    mm.anti_entropy_interval_sec = 3600;
    return mm;
}

size_t count_type(const std::vector<Record>& records, uint8_t type) {
    size_t n = 0;
    for (const Record& r : records) n += std::get<0>(r) == type ? 1 : 0;
    return n;
}

} // namespace

TEST(WriteBatch, WhatABatchWritesIsWhatTheSameWritesOneAtATimeWrite) {
    const std::vector<Write> writes = mixed_writes();

    TempDir one_dir("wb_single_");
    std::vector<ob::ob_status_t> single_status;
    std::vector<std::string> single_books;
    size_t single_pending = 0;
    {
        ob::Engine engine(one_dir.path, kNoAutoFlush);
        engine.open();
        for (const Write& w : writes) single_status.push_back(engine.apply_delta(w.update, w.levels.data()));
        for (const char* symbol : {"AAA", "BBB", "CCC"}) {
            for (const std::string& row : book(engine, symbol)) single_books.push_back(row);
        }
        single_pending = engine.stats().pending_rows;
        engine.close();
    }

    TempDir batch_dir("wb_batch_");
    std::vector<ob::WriteOutcome> outcomes(writes.size());
    std::vector<std::string> batch_books;
    size_t batch_pending = 0;
    {
        ob::Engine engine(batch_dir.path, kNoAutoFlush);
        engine.open();
        const std::vector<ob::ClientWrite> batch = as_client_writes(writes);
        engine.apply_deltas(batch, outcomes);
        for (const char* symbol : {"AAA", "BBB", "CCC"}) {
            for (const std::string& row : book(engine, symbol)) batch_books.push_back(row);
        }
        batch_pending = engine.stats().pending_rows;
        engine.close();
    }

    for (size_t i = 0; i < writes.size(); ++i) {
        EXPECT_TRUE(outcomes[i].error.empty()) << "write " << i << ": " << outcomes[i].error;
        EXPECT_EQ(outcomes[i].status, single_status[i]) << "write " << i;
    }
    EXPECT_EQ(batch_books, single_books);
    EXPECT_EQ(batch_pending, single_pending);

    const std::vector<Record> single_wal = wal_records(one_dir.path);
    const std::vector<Record> batch_wal  = wal_records(batch_dir.path);
    ASSERT_EQ(batch_wal.size(), single_wal.size());
    for (size_t i = 0; i < single_wal.size(); ++i) {
        EXPECT_EQ(batch_wal[i], single_wal[i]) << "WAL record " << i << " differs";
    }
    // The premises, so a change to the writes above cannot quietly stop testing them: the batch
    // wrote every write, and one of them was a GAP against its stream.
    EXPECT_EQ(count_type(single_wal, ob::WAL_RECORD_DELTA), writes.size());
    EXPECT_EQ(count_type(single_wal, ob::WAL_RECORD_GAP), 1u)
        << "the writes no longer skip a number, so the GAP a batch has to place is not tested";
}

TEST(ExchangeNames, ARejectedReplacementDoesNotTakeANumberOrChangeTheBook) {
    TempDir dir("wb_exchange_");
    ob::Engine engine(dir.path, kNoAutoFlush);
    engine.open();
    std::vector<Write> writes{
        make_write("A.B", ob::SIDE_BID, 1, 1000),
        make_write("A",   ob::SIDE_BID, 1, 2000),
        make_write("A.B", ob::SIDE_ASK, 1, 3000),
    };
    auto& alias = writes[1];
    std::memcpy(alias.update.exchange, "B.EX", sizeof("B.EX"));
    auto batch = as_client_writes(writes);
    batch[1].replace_side = true;
    std::vector<ob::WriteOutcome> outcomes(batch.size());
    engine.apply_deltas(batch, outcomes);
    EXPECT_EQ(outcomes[0].status, ob::OB_OK);
    EXPECT_EQ(outcomes[1].status, ob::OB_ERR_INVALID_ARG);
    EXPECT_EQ(outcomes[2].status, ob::OB_OK);

    alias.update.sequence_number = 3;
    EXPECT_EQ(engine.apply_delta_replicated(alias.update, alias.levels.data()), ob::OB_ERR_INVALID_ARG);
    std::vector<int64_t> prices;
    auto collect = [&](const ob::QueryResult& r) {
        prices.push_back(r.price);
        EXPECT_EQ(r.sequence_number, 2u);
    };
    EXPECT_FALSE(engine.read_book("A", "B.EX", 2, collect).empty());
    EXPECT_TRUE(prices.empty());
    EXPECT_TRUE(engine.read_book("A.B", "EX", 2, collect).empty());
    EXPECT_EQ(prices, (std::vector<int64_t>{writes[0].levels[0].price, writes[2].levels[0].price}));
    engine.close();

    std::vector<uint64_t> numbers;
    for (const Record& r : wal_records(dir.path)) {
        if (std::get<0>(r) == ob::WAL_RECORD_DELTA) numbers.push_back(std::get<1>(r));
    }
    EXPECT_EQ(numbers, (std::vector<uint64_t>{1, 2}));
}

TEST(ExchangeNames, APeerCannotClaimAnotherInstrumentsSequenceNumber) {
    TempDir dir("wb_exchange_mm_");
    ob::Engine engine(dir.path, kNoAutoFlush, ob::FsyncPolicy::INTERVAL, {}, {}, {}, {}, mm_config(1));
    engine.open();
    Write change = make_write("A", ob::SIDE_BID, 1, 1000, 1);
    std::memcpy(change.update.exchange, "B.EX", sizeof("B.EX"));
    auto deliver = [&](const Write& w) {
        const size_t size = sizeof(w.update) + sizeof(ob::Level);
        std::vector<uint8_t> bytes(size);
        std::memcpy(bytes.data(), &w.update, sizeof(w.update));
        std::memcpy(bytes.data() + sizeof(w.update), w.levels.data(), sizeof(ob::Level));
        ob::WALRecordV2 hdr{};
        hdr.record_type     = ob::WAL_RECORD_DELTA;
        hdr.version         = 1;
        hdr.origin_node_id  = 2;
        hdr.sequence_number = 1;
        hdr.payload_len     = static_cast<uint16_t>(size);
        return engine.multi_master_manager()->handle_remote_record(2, hdr, bytes.data(), bytes.size());
    };
    EXPECT_FALSE(deliver(change));
    EXPECT_TRUE(engine.holds_no_data());
    const Write good = make_write("A.B", ob::SIDE_ASK, 1, 2000, 1);
    EXPECT_TRUE(deliver(good));
    const auto rows = book(engine, "A.B");
    ASSERT_EQ(rows.size(), 1u);
    EXPECT_TRUE(rows.front().starts_with("1:0:")) << rows.front();
    engine.close();
}

TEST(WriteBatch, AMigratedSymbolIsRefusedAndTheWritesAroundItAreApplied) {
    TempDir dir("wb_migrated_");
    ob::Engine engine(dir.path, kNoAutoFlush);
    engine.open();
    engine.mark_symbol_migrated("MMM.EX");

    const std::vector<Write> writes = {
        make_write("AAA", ob::SIDE_BID, 1, 1'000),
        make_write("MMM", ob::SIDE_BID, 1, 2'000),
        make_write("AAA", ob::SIDE_ASK, 3, 3'000),
    };
    std::vector<ob::WriteOutcome> outcomes(writes.size());
    engine.apply_deltas(as_client_writes(writes), outcomes);

    EXPECT_EQ(outcomes[0].status, ob::OB_OK);
    EXPECT_EQ(outcomes[1].status, ob::OB_ERR_MIGRATED);
    EXPECT_EQ(outcomes[2].status, ob::OB_OK);
    for (const ob::WriteOutcome& o : outcomes) EXPECT_TRUE(o.error.empty()) << o.error;

    // Refused before it was numbered: the two writes of AAA are 1 and 2, and nothing of MMM is in
    // the WAL.
    std::vector<uint64_t> numbers;
    for (const Record& r : wal_records(dir.path)) {
        if (std::get<0>(r) != ob::WAL_RECORD_DELTA) continue;
        ob::DeltaUpdate d{};
        std::memcpy(&d, std::get<4>(r).data(), sizeof(d));
        EXPECT_STREQ(d.symbol, "AAA");
        numbers.push_back(std::get<1>(r));
    }
    EXPECT_EQ(numbers, (std::vector<uint64_t>{1, 2}));
    engine.close();
}

TEST(WriteBatch, MultiMasterWritesAreNumberedAndTickedInTheOrderGiven) {
    // Multi-master cannot be compared byte for byte - the HLC is the wall clock - so what is
    // compared is everything else, and what the HLC must do is asserted: each write its own tick,
    // in the order of the writes, as one call per write gave them.
    const std::vector<Write> writes = {
        make_write("AAA", ob::SIDE_BID, 1, 1'000),
        make_write("AAA", ob::SIDE_ASK, 20, 2'000),
        make_write("BBB", ob::SIDE_BID, 3, 3'000),
        make_write("AAA", ob::SIDE_BID, 1, 4'000),
    };

    TempDir one_dir("wb_mm_single_");
    std::vector<Record> single_wal;
    {
        ob::Engine engine(one_dir.path, kNoAutoFlush, ob::FsyncPolicy::INTERVAL, {}, {}, {}, {},
                          mm_config(1));
        engine.open();
        for (const Write& w : writes) {
            EXPECT_EQ(engine.apply_delta_mm(w.update, w.levels.data()), ob::OB_OK);
        }
        engine.close();
        single_wal = wal_records(one_dir.path);
    }

    TempDir batch_dir("wb_mm_batch_");
    std::vector<ob::HLCTimestamp> ticks;
    std::vector<Record> batch_wal;
    {
        ob::Engine engine(batch_dir.path, kNoAutoFlush, ob::FsyncPolicy::INTERVAL, {}, {}, {}, {},
                          mm_config(1));
        engine.open();
        std::vector<ob::WriteOutcome> outcomes(writes.size());
        engine.apply_deltas_mm(as_client_writes(writes), outcomes);
        for (const ob::WriteOutcome& o : outcomes) {
            EXPECT_EQ(o.status, ob::OB_OK);
            EXPECT_TRUE(o.error.empty()) << o.error;
        }
        engine.close();
        ob::WALReplayer replayer(batch_dir.path);
        replayer.replay_v2([&](const ob::WALReplayContext& ctx) {
            if (ctx.header.record_type == ob::WAL_RECORD_DELTA) ticks.push_back(ctx.hlc);
        });
        batch_wal = wal_records(batch_dir.path);
    }

    ASSERT_EQ(batch_wal.size(), single_wal.size());
    for (size_t i = 0; i < single_wal.size(); ++i) {
        EXPECT_EQ(batch_wal[i], single_wal[i]) << "WAL record " << i << " differs";
    }
    ASSERT_EQ(ticks.size(), writes.size());
    for (size_t i = 1; i < ticks.size(); ++i) {
        EXPECT_TRUE(ticks[i - 1] < ticks[i]) << "write " << i << " was not ticked after write "
                                             << i - 1;
    }
    for (const ob::HLCTimestamp& t : ticks) EXPECT_EQ(t.node_id, 1u);
}

TEST(WriteBatch, AnEmptyBatchTouchesNothing) {
    TempDir dir("wb_empty_");
    ob::Engine engine(dir.path, kNoAutoFlush);
    engine.open();
    const size_t before = wal_records(dir.path).size();
    engine.apply_deltas({}, {});
    EXPECT_EQ(wal_records(dir.path).size(), before);
    engine.close();
}

TEST(WriteBatch, TooFewOutcomesIsRefusedBeforeAnythingIsWritten) {
    // A write that could not be answered must not be applied: the outcome is the answer.
    TempDir dir("wb_outcomes_");
    ob::Engine engine(dir.path, kNoAutoFlush);
    engine.open();
    const std::vector<Write> writes = {make_write("AAA", ob::SIDE_BID, 1, 1'000),
                                       make_write("AAA", ob::SIDE_BID, 1, 2'000)};
    std::vector<ob::WriteOutcome> only_one(1);
    const size_t before = wal_records(dir.path).size();
    EXPECT_THROW(engine.apply_deltas(as_client_writes(writes), only_one), std::invalid_argument);
    EXPECT_EQ(wal_records(dir.path).size(), before);
    engine.close();
}

// ── One acquisition per batch ─────────────────────────────────────────────────

namespace {

std::string read_source(const std::string& rel) {
    std::ifstream in(std::string(OB_SOURCE_DIR) + "/" + rel);
    if (!in) return {};
    return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

/// `text` without its line comments. The bodies checked below explain themselves in prose that
/// names the lock they are about, and a count that includes the prose counts the explanation.
std::string without_comments(const std::string& text) {
    std::string out;
    std::size_t at = 0;
    while (at < text.size()) {
        const std::size_t comment = text.find("//", at);
        if (comment == std::string::npos) {
            out.append(text, at, std::string::npos);
            break;
        }
        out.append(text, at, comment - at);
        const std::size_t eol = text.find('\n', comment);
        if (eol == std::string::npos) break;
        at = eol;
    }
    return out;
}

/// The braced body of the definition whose signature begins with `signature`, comments removed,
/// or empty.
std::string definition_body(const std::string& src, const std::string& signature) {
    const std::size_t at = src.find("\n" + signature);
    if (at == std::string::npos) return {};
    std::size_t pos = src.find('{', at);
    if (pos == std::string::npos) return {};
    int depth = 0;
    const std::size_t start = pos;
    for (; pos < src.size(); ++pos) {
        if (src[pos] == '{') ++depth;
        if (src[pos] == '}' && --depth == 0) {
            return without_comments(src.substr(start, pos - start + 1));
        }
    }
    return {};
}

/// Whether position `at` of `body` is inside a `for`, `while` or `do` block. A call counted once
/// in the text is taken once per write if it sits in the loop over the writes, and that is the one
/// move a count cannot see - so the blocks enclosing it are read, by what opens each one.
bool inside_a_loop(const std::string& body, std::size_t at) {
    std::vector<bool> loops;   // one entry per open block: does it belong to a loop?
    for (std::size_t i = 0; i < at && i < body.size(); ++i) {
        if (body[i] == '{') {
            const std::size_t line = body.rfind('\n', i);
            const std::string head =
                body.substr(line == std::string::npos ? 0 : line + 1,
                            i - (line == std::string::npos ? 0 : line + 1));
            const auto starts = [&](const char* word) {
                const std::size_t w = head.find_first_not_of(" \t}");
                return w != std::string::npos && head.compare(w, std::strlen(word), word) == 0;
            };
            loops.push_back(starts("for ") || starts("for(") || starts("while ") ||
                            starts("while(") || starts("do ") || starts("do{"));
        } else if (body[i] == '}' && !loops.empty()) {
            loops.pop_back();
        }
    }
    for (const bool loop : loops) {
        if (loop) return true;
    }
    // And a loop without braces, whose body is one statement: on the line of its header, or on the
    // line after it. Mutation row 7 of #155 was `for (...) (void)wal_.append_batch(...)` - one line,
    // no block - and this function said no loop.
    const auto loop_header = [](const std::string& text) {
        const std::size_t w = text.find_first_not_of(" \t}");
        if (w == std::string::npos) return false;
        return text.compare(w, 4, "for ") == 0 || text.compare(w, 4, "for(") == 0 ||
               text.compare(w, 6, "while ") == 0 || text.compare(w, 6, "while(") == 0;
    };
    const std::size_t line_start = [&] {
        const std::size_t nl = body.rfind('\n', at);
        return nl == std::string::npos ? std::size_t{0} : nl + 1;
    }();
    if (loop_header(body.substr(line_start, at - line_start))) return true;
    if (line_start >= 2) {
        const std::size_t prev_end = line_start - 1;
        const std::size_t prev_nl = body.rfind('\n', prev_end - 1);
        const std::size_t prev_start = prev_nl == std::string::npos ? 0 : prev_nl + 1;
        std::string prev = body.substr(prev_start, prev_end - prev_start);
        prev.erase(prev.find_last_not_of(" \t") + 1);
        if (loop_header(prev) && !prev.empty() && prev.back() != '{' && prev.back() != ';') {
            return true;
        }
    }
    return false;
}

/// Whether position `at` of `body` is inside a block that took `lock` before it - a
/// `std::unique_lock<std::mutex> lock(mtx_);` or a `lock_guard` of it, in that block or in one
/// enclosing it. Stage 5 of #151 moved the flush tick's `fsync` out of such a block, and a sync put
/// back inside one reads the same in every behavioural test that does not time it.
bool inside_a_lock_of(const std::string& body, std::size_t at, const std::string& lock) {
    std::vector<bool> held;   // one entry per open block: was the lock taken in it?
    held.push_back(false);
    for (std::size_t i = 0; i < at && i < body.size(); ++i) {
        if (body[i] == '{') {
            held.push_back(false);
        } else if (body[i] == '}') {
            if (held.size() > 1) held.pop_back();
        } else if (body.compare(i, lock.size(), lock) == 0) {
            const std::size_t line = body.rfind('\n', i);
            const std::string head = body.substr(line == std::string::npos ? 0 : line + 1,
                                                 i - (line == std::string::npos ? 0 : line + 1));
            if (head.find("unique_lock") != std::string::npos ||
                head.find("lock_guard") != std::string::npos ||
                head.find("TimedLock") != std::string::npos) {   // a lock that times itself (#186)
                held.back() = true;
            }
        }
    }
    for (const bool h : held) {
        if (h) return true;
    }
    return false;
}

std::size_t occurrences(const std::string& text, const std::string& needle) {
    std::size_t n = 0;
    for (std::size_t at = text.find(needle); at != std::string::npos;
         at = text.find(needle, at + needle.size())) {
        ++n;
    }
    return n;
}

} // namespace

TEST(WriteBatchStatic, TheWritesOfABatchTakeTheLockOnceAndReachTheWalInOneCall) {
    // The behavioural tests above pass for a batch that takes the lock per write and appends per
    // write - that produces the same state, and it is exactly the convoy this stage removes
    // (futex calls 1 128 at one reactor, 1 485 158 at four, all in the write path). So the shape is
    // asserted where the state cannot say it.
    const std::string src = read_source("src/engine.cpp");
    ASSERT_FALSE(src.empty()) << "cannot read src/engine.cpp, so this test checks nothing";

    const std::string batch = definition_body(src, "void Engine::apply_local_writes(");
    ASSERT_FALSE(batch.empty()) << "Engine::apply_local_writes moved; this test would check nothing";

    EXPECT_EQ(occurrences(batch, "std::unique_lock<std::mutex> lock(mtx_);"), 1u)
        << "the batch takes the engine's lock more than once, or not in the one place it names";
    EXPECT_EQ(occurrences(batch, "mtx_"), 1u)
        << "something other than the one acquisition names mtx_ in the batch";
    EXPECT_EQ(occurrences(batch, "wal_.append_batch("), 1u)
        << "the batch does not reach the WAL in one call";
    EXPECT_EQ(occurrences(batch, "wal_.append("), 0u) << "a record of the batch is appended alone";
    EXPECT_EQ(occurrences(batch, "append_with_origin("), 0u)
        << "a record of the batch is appended alone";
    EXPECT_EQ(occurrences(batch, "append_gap("), 0u)
        << "a GAP is written ahead of the batch rather than in front of its record";
    EXPECT_EQ(occurrences(batch, "stamp_sequence("), 0u)
        << "stamp_sequence() writes its GAP record itself; a batch has to place it";
    EXPECT_EQ(occurrences(batch, "await_pending_room("), 1u)
        << "the batch waits for room more than once";

    // Once in the text is not once per batch if it is inside the loop over the writes.
    for (const char* call : {"std::unique_lock<std::mutex> lock(mtx_);", "await_pending_room(",
                             "wal_.append_batch("}) {
        const std::size_t at = batch.find(call);
        ASSERT_NE(at, std::string::npos) << call;
        EXPECT_FALSE(inside_a_loop(batch, at))
            << call << " is inside a loop over the writes, so it runs once per write";
    }
    // The rule is only worth something if it can see a loop: the numbering is one, and the
    // observation of each write's number is inside it.
    ASSERT_TRUE(inside_a_loop(batch, batch.find("observe_sequence(")))
        << "the loop detection no longer finds the loop the numbering runs in, so it sees nothing";

    // The peers are told after the lock is released (#80): `broadcast_local()` takes the mesh's
    // mutex, and the mesh's io loop holds it while it takes this one. Under the lock, a client
    // write and a received delta take the two in opposite orders.
    const std::size_t unlock = batch.find("lock.unlock();");
    const std::size_t peers  = batch.find("broadcast_to_peers(");
    ASSERT_NE(unlock, std::string::npos) << "the batch never releases the lock before the peers";
    ASSERT_NE(peers, std::string::npos) << "the batch does not tell the peers";
    EXPECT_LT(unlock, peers) << "the peers are told with the engine's lock held (#80)";
    EXPECT_EQ(occurrences(batch, "broadcast_to_peers("), 1u);

    // The single-write entry points are this with one write, so there is one path to keep right.
    for (const char* entry : {"ob_status_t Engine::apply_delta(",
                              "ob_status_t Engine::apply_delta_replicated(",
                              "ob_status_t Engine::apply_delta_mm("}) {
        const std::string body = definition_body(src, entry);
        ASSERT_FALSE(body.empty()) << entry << " moved";
        EXPECT_NE(body.find("apply_delta_impl("), std::string::npos) << entry;
        EXPECT_EQ(body.find("mtx_"), std::string::npos) << entry << " takes the lock itself";
    }
    const std::string impl = definition_body(src, "ob_status_t Engine::apply_delta_impl(");
    ASSERT_FALSE(impl.empty());
    EXPECT_NE(impl.find("apply_local_writes("), std::string::npos)
        << "a single write no longer goes through the batch";
    EXPECT_EQ(impl.find("mtx_"), std::string::npos);

    // The steps a written record takes run under the batch's lock and must not take it again.
    for (const char* step : {"void Engine::broadcast_to_replicas(",
                             "ob_status_t Engine::apply_in_memory(",
                             "void Engine::note_local_hlcs(",
                             "void Engine::broadcast_to_peers("}) {
        const std::string body = definition_body(src, step);
        ASSERT_FALSE(body.empty()) << step << " moved";
        EXPECT_EQ(body.find("mtx_"), std::string::npos) << step << " names the engine's lock";
    }
}

TEST(FlushTickStatic, TheTicksSyncDrainAndDeletingRunWithoutTheEnginesLock) {
    // Stage 5 of #151. The behavioural tests are in test_storage_faults.py - a writer timed while
    // the tick's sync, or a segment write inside its drain, is made to last seconds - and they need
    // the injector, which this suite does not load. A sync or a drain moved back under the lock
    // leaves every other test green, because the state it produces is the same; so the shape is
    // asserted here as well, where no node has to start.
    const std::string src = read_source("src/engine.cpp");
    ASSERT_FALSE(src.empty()) << "cannot read src/engine.cpp, so this test checks nothing";
    const std::string tick = definition_body(src, "void Engine::flush_tick(");
    ASSERT_FALSE(tick.empty()) << "Engine::flush_tick moved; this test would check nothing";

    // Taken as a plain lock or as a TimedLock (#186), which names the section a slow hold was in.
    const std::string lock = "lock(mtx_)";
    const std::string timed = "timed(mtx_";
    const auto locked = [&](const std::string& body_text, std::size_t at) {
        return inside_a_lock_of(body_text, at, lock) || inside_a_lock_of(body_text, at, timed);
    };
    // The ticket's steps live in `take_pending_synced()` since #190, shared with FLUSH and a
    // snapshot's cut, which synced under the lock until then: the one body is checked, and each of
    // the three is checked to call it without the lock and to sync no other way.
    const std::string synced = definition_body(src, "Engine::PendingQueue::Batch Engine::take_pending_synced(");
    ASSERT_FALSE(synced.empty()) << "Engine::take_pending_synced moved; this test would check nothing";
    const std::size_t perform = synced.find("wal_.perform_sync(");
    ASSERT_NE(perform, std::string::npos) << "the rows are not taken with a sync ticket";
    EXPECT_FALSE(locked(synced, perform))
        << "the WAL is synced with the engine's lock held, so every writer waits for the fsync "
           "(7.9 ms at p50 and 25.8 at worst in the tick, 759 ms of a backup's cut, measured)";
    for (const char* step : {"wal_.prepare_sync(", "wal_.complete_sync(", "pending_rows_.take_all()"}) {
        const std::size_t at = synced.find(step);
        ASSERT_NE(at, std::string::npos) << step;
        EXPECT_TRUE(locked(synced, at))
            << step << " runs without the engine's lock, and a writer appends to the WAL and the "
                       "queue under it";
    }
    EXPECT_EQ(occurrences(synced, "wal_.sync()"), 0u);
    for (const char* caller : {"void Engine::flush_tick(", "void Engine::flush_everything(",
                               "Engine::SnapshotWithSequenceState Engine::create_snapshot_with_sequence_state("}) {
        const std::string body = definition_body(src, caller);
        ASSERT_FALSE(body.empty()) << caller << " moved; this test would check nothing";
        const std::size_t at = body.find("take_pending_synced(");
        ASSERT_NE(at, std::string::npos) << caller << " takes its rows some other way";
        EXPECT_FALSE(locked(body, at)) << caller << " takes its rows with the engine's lock already held";
        EXPECT_EQ(occurrences(body, "wal_.sync()"), 0u)
            << caller << " also syncs the WAL the old way, under the lock";
        const std::size_t drains = body.find("drain_batch(batch, covered, /*mtx_held=*/false)");
        ASSERT_NE(drains, std::string::npos) << caller << " does not drain its rows without the lock";
        EXPECT_FALSE(locked(body, drains)) << caller << " drains with the engine's lock held";
    }
    const std::size_t drain = tick.find("drain_batch(batch, covered, /*mtx_held=*/false)");
    ASSERT_NE(drain, std::string::npos) << "the tick does not drain its batch without the lock";
    // A slow sync begins admission before the drain lets the writers it held go (#190, step 8).
    const std::size_t slow_sync = tick.find("admission_.on_slow_sync(");
    ASSERT_NE(slow_sync, std::string::npos) << "the tick no longer tells admission of a slow sync";
    EXPECT_LT(slow_sync, drain)
        << "admission hears of a slow sync after the drain, so the writers it let go write at full "
           "speed until the tick ends (36 ms, a third of the queue, measured at 30 MB/s)";
    EXPECT_FALSE(locked(tick, drain))
        << "the flush tick drains with the engine's lock held, so every writer waits for ~640k rows "
           "to reach their stores (11 ms at p99.9 with only the sync outside, measured)";

    // And the deleting the tick does after its segments: an unlink of a 512 MB WAL file, or of every
    // file of every expired segment, decided under the lock and done without it - the WAL's files on a
    // thread of their own since #277, which the tick asks without the lock.
    for (const char* unlink : {"ask_wal_removal(safe_truncate)",
                               "combined_store_.delete_expired_segments(cutoff_ns)"}) {
        const std::size_t at = tick.find(unlink);
        ASSERT_NE(at, std::string::npos) << unlink << " moved; this test would check nothing";
        EXPECT_FALSE(locked(tick, at))
            << unlink << " deletes files with the engine's lock held, so every writer waits for it";
    }
    const std::string removal = definition_body(src, "void Engine::wal_removal_loop(");
    ASSERT_FALSE(removal.empty()) << "Engine::wal_removal_loop moved; this test would check nothing";
    const std::size_t removes = removal.find("wal_.truncate_before(before)");
    ASSERT_NE(removes, std::string::npos) << "the removal thread removes the WAL's files some other way";
    EXPECT_FALSE(locked(removal, removes))
        << "the WAL's files are removed with the engine's lock held, so every writer waits for it";
    const std::size_t floor = tick.find("safe_truncate = retention_floor_.file_index");
    ASSERT_NE(floor, std::string::npos) << "the truncation no longer reads the retention floor";
    EXPECT_TRUE(locked(tick, floor))
        << "the retention floor is read without the engine's lock";

    // The detection is only worth something if it can tell the two apart in a body it did not
    // write: a lock in an inner block is out of scope once the block closes.
    const std::string held = "{ std::unique_lock<std::mutex> lock(mtx_); x(); }";
    const std::string released = "{ { std::unique_lock<std::mutex> lock(mtx_); } x(); }";
    EXPECT_TRUE(inside_a_lock_of(held, held.find("x()"), lock));
    EXPECT_FALSE(inside_a_lock_of(released, released.find("x()"), lock));
    const std::string held_timed = "{ TimedLock timed(mtx_, \"a\"); x(); }";
    const std::string released_timed = "{ { TimedLock timed(mtx_, \"a\"); } x(); }";
    EXPECT_TRUE(locked(held_timed, held_timed.find("x()")));
    EXPECT_FALSE(locked(released_timed, released_timed.find("x()")));
}
