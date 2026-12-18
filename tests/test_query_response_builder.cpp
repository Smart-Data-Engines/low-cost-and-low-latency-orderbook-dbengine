// #49 step 3: a SELECT's reply built row by row, as the engine hands the rows over.
//
// The server collected every row of a SELECT in a vector before it formatted one. It formats each
// row as it arrives now, through QueryResponseBuilder - which has to write the bytes
// format_query_response() writes, for every list of columns, because the reply is a wire format.
// And it can write the header at the first row only because the engine fills a query's shape
// before it hands over one: the second half of this file holds the engine to that, for each kind
// of query that hands over rows.

#include "orderbook/aggregation.hpp"
#include "orderbook/columnar_store.hpp"
#include "orderbook/command_parser.hpp"
#include "orderbook/compression.hpp"
#include "orderbook/engine.hpp"
#include "orderbook/logger.hpp"
#include "orderbook/query_columns.hpp"
#include "orderbook/query_engine.hpp"
#include "orderbook/response_formatter.hpp"
#include "orderbook/soa_buffer.hpp"
#include "orderbook/tcp_server.hpp"

#include <gtest/gtest.h>
#include <rapidcheck.h>
#include <rapidcheck/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

namespace fs = std::filesystem;

namespace {

std::string built(const std::vector<ob::QueryResult>& rows, const std::vector<ob::QueryColumn>& columns) {
    ob::QueryShape shape;
    shape.columns = columns;
    ob::QueryResponseBuilder reply(shape);
    for (const auto& r : rows) reply.add(r);
    return reply.finish();
}

ob::QueryResult a_row(uint64_t ts, int64_t price, uint64_t qty, uint32_t cnt, uint8_t side,
                      uint16_t level, uint64_t seq) {
    ob::QueryResult r{};
    r.timestamp_ns = ts;
    r.price = price;
    r.quantity = qty;
    r.order_count = cnt;
    r.side = side;
    r.level = level;
    r.sequence_number = seq;
    return r;
}

}  // namespace

// ── The bytes ─────────────────────────────────────────────────────────────────

// Any rows, any list of columns - the seven, a narrowing, repeats, none - and the bytes are
// format_query_response()'s. Fields are drawn at full size (pitfall 531): a draw scaled by the
// case's size would leave the widest numbers, the ones the row buffer is sized for, nearly unseen.
RC_GTEST_PROP(QueryResponseBuilderProperty, WritesTheBytesFormatQueryResponseWrites, ()) {
    const auto column = rc::gen::element(ob::QueryColumn::TimestampNs, ob::QueryColumn::Price,
                                         ob::QueryColumn::Quantity, ob::QueryColumn::OrderCount,
                                         ob::QueryColumn::Side, ob::QueryColumn::Level,
                                         ob::QueryColumn::SequenceNumber);
    const auto columns = *rc::gen::weightedOneOf<std::vector<ob::QueryColumn>>({
        {2, rc::gen::just(ob::all_query_columns())},
        {3, rc::gen::container<std::vector<ob::QueryColumn>>(column)},
    });
    const auto n = *rc::gen::inRange<size_t>(0, 200);
    // The time and the sequence number repeat as an update's levels and a book's rows repeat them (#291):
    // most from a pool of three, so that a value comes back after another - the field's text kept must
    // be its value's, not merely the last one written.
    const auto pool = *rc::gen::container<std::vector<uint64_t>>(3, rc::gen::resize(100, rc::gen::arbitrary<uint64_t>()));
    const auto repeating = rc::gen::weightedOneOf<uint64_t>({{1, rc::gen::resize(100, rc::gen::arbitrary<uint64_t>())},
                                                             {3, rc::gen::elementOf(pool)}});
    std::vector<ob::QueryResult> rows;
    rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        rows.push_back(a_row(*repeating,
                             *rc::gen::resize(100, rc::gen::arbitrary<int64_t>()),
                             *rc::gen::resize(100, rc::gen::arbitrary<uint64_t>()),
                             *rc::gen::resize(100, rc::gen::arbitrary<uint32_t>()),
                             *rc::gen::resize(100, rc::gen::arbitrary<uint8_t>()),
                             *rc::gen::resize(100, rc::gen::arbitrary<uint16_t>()),
                             *repeating));
    }
    RC_ASSERT(built(rows, columns) == ob::format_query_response(rows, columns));
}

// OB-12: the same rows handed over as a batch's columns rather than one result each, in batches of
// any size and with rows of the columns left out between the chosen ones - the bytes are add()'s.
// The sequence number is the one field whose column and result differ in type (int64 in a segment,
// uint64 in a result), and drawing it at full size is what holds the cast that keeps them one.
RC_GTEST_PROP(QueryResponseBuilderProperty, RowsFromBatchesAreTheBytesOfTheSameRowsAsResults, ()) {
    const auto column = rc::gen::element(ob::QueryColumn::TimestampNs, ob::QueryColumn::Price,
                                         ob::QueryColumn::Quantity, ob::QueryColumn::OrderCount,
                                         ob::QueryColumn::Side, ob::QueryColumn::Level,
                                         ob::QueryColumn::SequenceNumber);
    const auto columns = *rc::gen::weightedOneOf<std::vector<ob::QueryColumn>>({
        {2, rc::gen::just(ob::all_query_columns())},
        {3, rc::gen::nonEmpty(rc::gen::container<std::vector<ob::QueryColumn>>(column))},
    });
    const auto n = *rc::gen::inRange<size_t>(0, 300);
    std::vector<uint64_t> ts(n), qty(n);
    std::vector<int64_t> price(n), seq(n);
    std::vector<uint32_t> cnt(n);
    std::vector<uint8_t> side(n);
    std::vector<uint16_t> level(n);
    // Repeating times and sequence numbers, as in the property above (#291).
    const auto pool = *rc::gen::container<std::vector<uint64_t>>(3, rc::gen::resize(100, rc::gen::arbitrary<uint64_t>()));
    const auto repeating = rc::gen::weightedOneOf<uint64_t>({{1, rc::gen::resize(100, rc::gen::arbitrary<uint64_t>())},
                                                             {3, rc::gen::elementOf(pool)}});
    for (size_t i = 0; i < n; ++i) {
        ts[i]    = *repeating;
        price[i] = *rc::gen::resize(100, rc::gen::arbitrary<int64_t>());
        qty[i]   = *rc::gen::resize(100, rc::gen::arbitrary<uint64_t>());
        cnt[i]   = *rc::gen::resize(100, rc::gen::arbitrary<uint32_t>());
        side[i]  = *rc::gen::resize(100, rc::gen::arbitrary<uint8_t>());
        level[i] = *rc::gen::resize(100, rc::gen::arbitrary<uint16_t>());
        seq[i]   = static_cast<int64_t>(*repeating);
    }
    std::vector<uint32_t> chosen;
    for (size_t i = 0; i < n; ++i) {
        if (*rc::gen::inRange(0, 4) != 0) chosen.push_back(static_cast<uint32_t>(i));
    }
    std::vector<ob::QueryResult> results;
    for (const uint32_t i : chosen) {
        results.push_back(a_row(ts[i], price[i], qty[i], cnt[i], side[i], level[i],
                                static_cast<uint64_t>(seq[i])));
    }
    ob::QueryShape shape;
    shape.columns = columns;
    ob::QueryResponseBuilder from_batches(shape);
    for (size_t at = 0; at < chosen.size();) {
        const size_t take = std::min(chosen.size() - at, *rc::gen::inRange<size_t>(1, 120));
        ob::RowBatch b{ts, price, qty, cnt, side, level, seq,
                       std::span<const uint32_t>(chosen.data() + at, take)};
        from_batches.add_rows(b);
        at += take;
    }
    RC_ASSERT(from_batches.finish() == built(results, columns));
}

// The scalar writer is the byte oracle for both direct scans and worker parts (#295).
// Exercise every prefix width and let a LIMIT cut through a run of equal prefixes.
TEST(QueryResponseBuilder, PricePrefixesPreserveEveryByteOfSelectedRows) {
    std::vector<int64_t> price{INT64_MIN, -100'000'000, -1, 0, 99'999'999};
    for (int64_t high = 1; high < 100'000'000; high *= 10) {
        const int64_t base = high * 100'000'000;
        price.insert(price.end(), {base, base + 1, base + 90'000'000, base + 99'999'999});
    }
    price.insert(price.end(), {9'999'999'900'000'000, 9'999'999'999'999'999,
                               10'000'000'000'000'000, INT64_MAX, 100'000'002, 100'000'000});
    // Select the prefix writer before crossing the edges of the eligible range.
    price.insert(price.begin(), 34, 6'100'000'000'000LL);
    const size_t n = price.size();
    std::vector<uint64_t> ts(n, 123), qty(n, UINT64_MAX);
    std::vector<uint32_t> cnt(n, 5), chosen;
    std::vector<uint8_t> side(n, 1);
    std::vector<uint16_t> level(n, 42);
    std::vector<int64_t> seq(n, -1);
    std::vector<ob::QueryResult> expected;
    for (uint32_t i = 0; i < n; ++i) {
        if (i == 7) continue;  // A filtered-out row still has a price in the column.
        chosen.push_back(i);
        expected.push_back(a_row(ts[i], price[i], qty[i], cnt[i], side[i], level[i], UINT64_MAX));
    }
    ob::QueryShape shape;
    shape.columns = ob::all_query_columns();
    const ob::RowBatch batch{ts, price, qty, cnt, side, level, seq, chosen};
    for (const bool lz4 : {false, true}) {
        const ob::AnswerCeiling room{1u << 20, lz4};
        ob::QueryResponseBuilder scalar(shape, {}, room);
        ob::QueryResponseBuilder direct(shape, {}, room);
        ob::QueryResponseBuilder pooled(shape, {}, room);
        const size_t limit = chosen.size() - 1;
        auto part = pooled.part(limit);
        const auto verdict = part->take(batch);
        ASSERT_TRUE(verdict.stop);
        EXPECT_EQ(verdict.at, limit - 1);
        ASSERT_EQ(part->rows(), limit);
        pooled.add_part(*part, limit);
        auto selected = batch;
        selected.rows = batch.rows.first(limit);
        direct.add_rows(selected);
        for (size_t j = 0; j < limit; ++j) scalar.add(expected[j]);
        const std::string bytes = scalar.finish();
        EXPECT_EQ(direct.finish(), bytes);
        EXPECT_EQ(pooled.finish(), bytes);
        if (!lz4) {
            for (size_t cap : {bytes.size() - 1, bytes.size()}) {
                ob::QueryResponseBuilder bounded(shape, {}, ob::AnswerCeiling{cap, false});
                bounded.add_rows(selected);
                EXPECT_EQ(bounded.full(), cap < bytes.size());
                if (!bounded.full()) {
                    EXPECT_EQ(bounded.finish(), bytes);
                }
            }
        }
    }
}

TEST(QueryResponseBuilder, PricePrefixHitsAreLocalToEachBatch) {
    // The negative price uses the signed path and leaves the previous prefix intact.
    // The second batch starts with the first one's final prefix, but with a fresh cache.
    std::vector<int64_t> price(33, 100'000'000);
    price.insert(price.end(), {100'000'007, -7, 100'000'010, 200'000'000});
    price.insert(price.end(), 33, 200'000'001);
    price.push_back(300'000'001);
    const std::vector<uint64_t> ts(price.size(), 1), qty(price.size(), 2);
    const std::vector<int64_t> seq(price.size(), 3);
    const std::vector<uint32_t> cnt(price.size(), 4);
    const std::vector<uint8_t> side(price.size(), 0);
    const std::vector<uint16_t> level(price.size(), 0);
    std::vector<uint32_t> chosen;
    for (uint32_t i = 0; i < price.size(); ++i) chosen.push_back(i);
    ob::QueryShape shape;
    shape.columns = ob::all_query_columns();
    ob::QueryResponseBuilder reply(shape);
    const std::span<const uint32_t> rows(chosen);
    auto& logger = ob::StructuredLogger::instance();
    const auto previous = logger.level();
    testing::internal::CaptureStderr();
    logger.set_level(ob::LogLevel::DEBUG);
    reply.add_rows({ts, price, qty, cnt, side, level, seq, rows.first(37)});
    reply.add_rows({ts, price, qty, cnt, side, level, seq, rows.subspan(37)});
    logger.set_level(previous);
    const std::string log = testing::internal::GetCapturedStderr();
    const bool little = std::endian::native == std::endian::little;
    EXPECT_NE(log.find("rows=37 price_prefix_hits=" + std::to_string(little ? 34 : 0)), std::string::npos) << log;
    EXPECT_NE(log.find("rows=34 price_prefix_hits=" + std::to_string(little ? 32 : 0)), std::string::npos) << log;
    EXPECT_EQ(std::count(log.begin(), log.end(), '\n'), 2) << log;
    EXPECT_EQ(log.find("100000007"), std::string::npos);
}

TEST(QueryResponseBuilder, PricePrefixSamplingUsesOnlyTheRowsBeingWritten) {
    // Every other price is unselected. The final rows repeat even when the sample
    // would choose the ordinary writer. A part can stop inside the sample.
    constexpr size_t n = 80;
    const std::vector<uint64_t> ts(n, 1), qty(n, 2);
    const std::vector<int64_t> seq(n, 3);
    const std::vector<uint32_t> cnt(n, 4);
    const std::vector<uint8_t> side(n, 0);
    const std::vector<uint16_t> level(n, 0);
    ob::QueryShape shape;
    shape.columns = ob::all_query_columns();
    auto check = [&](size_t limit, uint32_t changes, size_t hits) {
        std::vector<uint32_t> chosen;
        std::vector<int64_t> price(n, -1);
        std::vector<ob::QueryResult> expected;
        for (uint32_t i = 0; i < n / 2; ++i) {
            const uint32_t k = 2 * i + 1;
            chosen.push_back(k);
            price[k] = (1 + std::min(i, changes)) * 100'000'000LL + i;
            if (i < limit) expected.push_back(a_row(1, price[k], 2, 4, 0, 0, 3));
        }
        ob::QueryResponseBuilder reply(shape);
        auto part = reply.part(limit);
        auto& logger = ob::StructuredLogger::instance();
        const auto previous = logger.level();
        testing::internal::CaptureStderr();
        logger.set_level(ob::LogLevel::DEBUG);
        const auto verdict = part->take({ts, price, qty, cnt, side, level, seq, chosen});
        logger.set_level(previous);
        const auto log = testing::internal::GetCapturedStderr();
        ASSERT_TRUE(verdict.stop);
        ASSERT_EQ(part->rows(), limit);
        reply.add_part(*part, limit);
        EXPECT_EQ(reply.finish(), built(expected, shape.columns));
        if (std::endian::native != std::endian::little) hits = 0;
        const auto message = "rows=" + std::to_string(limit) + " price_prefix_hits=" + std::to_string(hits);
        EXPECT_NE(log.find(message), std::string::npos) << log;
    };
    check(32, 0, 0);    // Too short to sample, despite every prefix matching.
    check(33, 10, 22);  // Exactly 22 of 32 adjacent pairs match.
    check(40, 11, 0);   // Only 21 match in the sample.
    check(40, 10, 29);  // The chosen writer also handles the seven remaining rows.
}

// #253: a reply written in room it is given - the session's send buffer, lent - is the bytes a reply
// written in a string of its own is, whatever the room held, and gives the room back: finish()'s
// string has at least its capacity. Batches of every size, so that the reply grows within the room
// and, with less room than it needs, past it.
TEST(QueryResponseBuilder, AReplyWrittenInRoomItIsGivenIsTheSameBytesAndKeepsTheRoom) {
    const size_t n = 50'000;
    std::vector<uint64_t> ts(n), qty(n);
    std::vector<int64_t> price(n), seq(n);
    std::vector<uint32_t> cnt(n);
    std::vector<uint8_t> side(n);
    std::vector<uint16_t> level(n);
    std::vector<uint32_t> chosen(n);
    for (size_t i = 0; i < n; ++i) {
        ts[i] = 1'790'000'000'000'000'000ULL + i * 1'000'003ULL;
        price[i] = (i % 3 == 0 ? -1 : 1) * static_cast<int64_t>(i * 7919);
        qty[i] = i * i;
        cnt[i] = static_cast<uint32_t>(i % 100);
        side[i] = static_cast<uint8_t>(i % 2);
        level[i] = static_cast<uint16_t>(i % 20);
        seq[i] = static_cast<int64_t>(i);
        chosen[i] = static_cast<uint32_t>(i);
    }
    ob::QueryShape shape;
    shape.columns = ob::all_query_columns();
    const auto write = [&](ob::QueryResponseBuilder& reply) {
        for (size_t at = 0, take = 1; at < n; at += take, take = std::min(take * 3, size_t{2048})) {
            take = std::min(take, n - at);
            reply.add_rows(ob::RowBatch{ts, price, qty, cnt, side, level, seq,
                                        std::span<const uint32_t>(chosen.data() + at, take)});
        }
        return reply.finish();
    };
    ob::QueryResponseBuilder plain(shape);
    const std::string expected = write(plain);
    for (const size_t room_bytes : {size_t{0}, size_t{4096}, size_t{1} << 20, size_t{8} << 20}) {
        std::string room(64, 'r');   // what the room held is not the reply's
        room.reserve(room_bytes);
        const size_t capacity = room.capacity();
        ob::QueryResponseBuilder in_room(shape, std::move(room));
        const std::string reply = write(in_room);
        // Compared with ==, and where they part reported: EXPECT_EQ on two replies of 50 000 lines
        // diffs them line by line, and a failing one took the laptop's memory (pitfall 637).
        const auto parted = std::mismatch(reply.begin(), reply.end(), expected.begin(), expected.end());
        EXPECT_TRUE(reply == expected)
            << "in a room of " << room_bytes << " bytes the reply of " << reply.size()
            << " bytes parts from the expected " << expected.size() << " at byte "
            << (parted.first - reply.begin());
        EXPECT_GE(reply.capacity(), capacity) << "the room was not given back with the reply";
    }
}

// #293: a read the engine hands back before its first result gives the builder's room back whole -
// emptied, its memory and its capacity the room's - in text and in LZ4 alike; and once a result has
// started the reply, nothing is given back: the reply keeps what it wrote and answers as a builder
// never asked does.
TEST(QueryResponseBuilder, ItsRoomIsGivenBackWholeBeforeTheFirstResultAndNotAfter) {
    ob::QueryShape shape;
    shape.columns = ob::all_query_columns();
    for (const bool lz4 : {false, true}) {
        std::string room(100, 'r');
        room.reserve(size_t{1} << 20);
        const char* const memory = room.data();
        ob::QueryResponseBuilder handed_back(shape, std::move(room), ob::AnswerCeiling{size_t{64} << 20, lz4});
        const std::string back = handed_back.give_back_room();
        EXPECT_TRUE(back.empty()) << "lz4 " << lz4;
        EXPECT_GE(back.capacity(), size_t{1} << 20) << "lz4 " << lz4;
        EXPECT_EQ(back.data(), memory) << "the room given back is not the room given, lz4 " << lz4;

        const ob::QueryResult row = a_row(1'790'000'000'000'000'000ULL, -12345, 7, 3, 1, 4, 99);
        std::string started_room;
        started_room.reserve(size_t{1} << 20);
        ob::QueryResponseBuilder asked(shape, std::move(started_room), ob::AnswerCeiling{size_t{64} << 20, lz4});
        asked.add(row);
        EXPECT_EQ(asked.give_back_room().capacity(), std::string().capacity())
            << "a room was given back from a reply begun, lz4 " << lz4;
        ob::QueryResponseBuilder plain(shape, std::string(), ob::AnswerCeiling{size_t{64} << 20, lz4});
        plain.add(row);
        EXPECT_TRUE(asked.finish() == plain.finish()) << "the reply asked for its room is not the same, lz4 " << lz4;
    }
}

// #246, stage 2: a part of an answer formats at most its LIMIT of rows - no part of an answer of N
// rows needs more - and stops there, and the first n of its rows copied onto a reply are the bytes
// add_rows() writes for them.
TEST(QueryResponseBuilder, APartTakesNoMoreRowsThanItsLimitAndGivesUpItsFirstOnesAsTheyWereAdded) {
    std::vector<uint64_t> ts(3000), qty(3000);
    std::vector<int64_t> price(3000), seq(3000);
    std::vector<uint32_t> cnt(3000);
    std::vector<uint8_t> side(3000);
    std::vector<uint16_t> level(3000);
    std::vector<uint32_t> all(3000);
    for (uint32_t i = 0; i < 3000; ++i) {
        ts[i] = 1'790'000'000'000'000'000ULL + i;
        price[i] = 1000 + i;
        qty[i] = i % 17;
        all[i] = i;
    }
    ob::QueryShape shape;
    shape.columns = {ob::QueryColumn::TimestampNs, ob::QueryColumn::Price, ob::QueryColumn::Quantity};
    const ob::RowBatch batch{ts, price, qty, cnt, side, level, seq, std::span<const uint32_t>(all)};
    // Every count of rows a reply can take of a part, the part's own rows and all but one included.
    for (uint64_t n = 0; n <= 10; ++n) {
        ob::QueryResponseBuilder parts(shape);
        auto part = parts.part(10);
        const ob::BatchVerdict verdict = part->take(batch);
        EXPECT_EQ(part->rows(), 10u);
        EXPECT_TRUE(verdict.stop);
        EXPECT_EQ(verdict.at, 9u);
        parts.add_part(*part, n);

        ob::QueryResponseBuilder direct(shape);
        ob::RowBatch first = batch;
        first.rows = first.rows.first(static_cast<size_t>(n));
        direct.add_rows(first);
        EXPECT_EQ(parts.finish(), direct.finish()) << n << " rows of the part";
    }
}

TEST(QueryResponseBuilder, NoRowIsTheHeaderAndTheTerminator) {
    for (const auto& columns : std::vector<std::vector<ob::QueryColumn>>{
             ob::all_query_columns(), {ob::QueryColumn::Price}, {}}) {
        EXPECT_EQ(built({}, columns), ob::format_query_response({}, columns));
    }
}

TEST(QueryResponseBuilder, EveryFieldAtItsTypesLimit) {
    const std::vector<ob::QueryResult> rows = {
        a_row(UINT64_MAX, INT64_MIN, UINT64_MAX, UINT32_MAX, UINT8_MAX, UINT16_MAX, UINT64_MAX),
        a_row(0, INT64_MAX, 0, 0, 0, 0, 0)};
    EXPECT_EQ(built(rows, ob::all_query_columns()), ob::format_query_response(rows, ob::all_query_columns()));
    const std::vector<ob::QueryColumn> twice(20, ob::QueryColumn::SequenceNumber);
    EXPECT_EQ(built(rows, twice), ob::format_query_response(rows, twice));
}

// #227 writes the rows into the reply itself, which is sized ahead of them and cut to them at the
// end. Replies many times the size the reply starts at, of rows as wide as a row can be and as
// narrow, grow over and over - and must still be format_query_response()'s bytes, with nothing of
// the room ahead of the rows answered.
TEST(QueryResponseBuilder, AReplyGrownManyTimesOverIsTheSameBytes) {
    std::vector<ob::QueryResult> rows;
    for (uint64_t i = 0; i < 20'000; ++i) {
        rows.push_back(i % 2 ? a_row(UINT64_MAX - i, INT64_MIN + static_cast<int64_t>(i), UINT64_MAX,
                                     UINT32_MAX, UINT8_MAX, UINT16_MAX, UINT64_MAX - i)
                             : a_row(i, static_cast<int64_t>(i), i, 0, 0, 0, i));
    }
    for (const auto& columns : std::vector<std::vector<ob::QueryColumn>>{
             ob::all_query_columns(),
             {ob::QueryColumn::TimestampNs, ob::QueryColumn::Price, ob::QueryColumn::Quantity},
             std::vector<ob::QueryColumn>(20, ob::QueryColumn::SequenceNumber)}) {
        for (size_t n : {size_t{1}, size_t{97}, size_t{2'000}, rows.size()}) {
            const std::vector<ob::QueryResult> some(rows.begin(),
                                                    rows.begin() + static_cast<std::ptrdiff_t>(n));
            const std::string reply = built(some, columns);
            EXPECT_EQ(reply, ob::format_query_response(some, columns))
                << n << " rows of " << columns.size() << " columns";
            EXPECT_EQ(reply.find('\0'), std::string::npos)
                << "a byte of the room ahead of the rows was answered";
        }
    }
}

// An aggregate query hands over one result with its aggregates set and its row fields zero; the
// reply is the aggregates', as the server answered when it looked at the first row it collected.
TEST(QueryResponseBuilder, AFirstResultWithAggregatesIsAnsweredAsAggregates) {
    ob::QueryResult agg{};
    agg.agg_values.push_back(ob::AggValue{"SPREAD(*)", 1000, false, 1});
    agg.agg_values.push_back(ob::AggValue{"MID_PRICE(*)", 0, true, 1'000'000});
    ob::QueryShape shape;
    shape.is_aggregate = true;
    ob::QueryResponseBuilder reply(shape);
    reply.add(agg);
    EXPECT_EQ(reply.finish(), ob::format_agg_response(agg.agg_values));
}

// The builder reads the shape it was given when the first row comes, not when it is made: the
// server makes it before the engine has parsed the query.
TEST(QueryResponseBuilder, TheHeaderIsTheShapeWhenTheFirstRowComes) {
    ob::QueryShape shape;
    ob::QueryResponseBuilder reply(shape);
    shape.columns = {ob::QueryColumn::Quantity, ob::QueryColumn::Price};
    reply.add(a_row(1, -2, 3, 4, 1, 5, 6));
    EXPECT_EQ(reply.finish(), "OK\nquantity\tprice\n3\t-2\n\n");
}

// ── What the builder needs of the engine ──────────────────────────────────────

namespace {

std::atomic<uint64_t> g_counter{0};

std::string made(const fs::path& dir) {
    fs::create_directories(dir);
    return dir.string();
}

struct Fixture {
    fs::path dir;
    ob::ColumnarStore store;
    ob::AggregationEngine agg;
    std::shared_ptr<ob::SoABuffer> book{std::make_shared<ob::SoABuffer>()};
    std::unordered_map<std::string, std::shared_ptr<ob::SoABuffer>> live;
    ob::QueryEngine engine;

    Fixture()
        : dir(fs::temp_directory_path() / ("ob_reply_builder_" + std::to_string(::getpid()) + "_" +
                                           std::to_string(g_counter.fetch_add(1))))
        , store(made(dir))
        , engine(store,
                 [this](const std::string& key) -> std::shared_ptr<ob::SoABuffer> {
                     auto it = live.find(key);
                     return it == live.end() ? nullptr : it->second;
                 },
                 agg) {
        std::strncpy(book->symbol, "RB", sizeof(book->symbol) - 1);
        std::strncpy(book->exchange, "EX", sizeof(book->exchange) - 1);
        book->last_timestamp_ns = 1'790'000'000'000'000'000ULL;
        EXPECT_EQ(ob::insert_level(book->bid, 100, 5, 1, /*descending=*/true), ob::OB_OK);
        EXPECT_EQ(ob::insert_level(book->ask, 101, 7, 1, /*descending=*/false), ob::OB_OK);
        live["RB.EX"] = book;

        store.set_symbol_exchange("RB", "EX");
        for (uint64_t i = 0; i < 50; ++i) {
            ob::SnapshotRow r{};
            r.timestamp_ns = 1'790'000'000'000'000'000ULL + i * 1'000;
            r.sequence_number = i + 1;
            r.side = static_cast<uint8_t>(i % 2);
            r.level_index = static_cast<uint16_t>(i % 5);
            r.price = 10'000 + static_cast<int64_t>(i);
            r.quantity = 1 + i;
            r.order_count = 1;
            store.append(r);
        }
        EXPECT_TRUE(store.flush_segment().has_value());
    }
    ~Fixture() {
        store.close();
        std::error_code ec;
        fs::remove_all(dir, ec);
    }
};

struct Seen {
    size_t results = 0;
    std::vector<ob::QueryColumn> columns_at_first;
    bool aggregate_at_first = false;
};

Seen run(Fixture& fx, const std::string& sql, ob::QueryShape& shape) {
    Seen seen;
    const std::string err = fx.engine.execute(sql, [&](const ob::QueryResult&) {
        if (seen.results++ == 0) {
            seen.columns_at_first = shape.columns;
            seen.aggregate_at_first = shape.is_aggregate;
        }
    }, shape);
    EXPECT_TRUE(err.empty()) << sql << ": " << err;
    return seen;
}

}  // namespace

TEST(QueryShapeBeforeRows, ARowScanHasItsColumnsBeforeItsFirstRow) {
    Fixture fx;
    ob::QueryShape shape;
    const Seen seen = run(fx, "SELECT price, quantity FROM 'RB'.'EX' WHERE timestamp BETWEEN 0 AND "
                              "9999999999999999999", shape);
    ASSERT_EQ(seen.results, 50u);
    EXPECT_EQ(seen.columns_at_first,
              (std::vector<ob::QueryColumn>{ob::QueryColumn::Price, ob::QueryColumn::Quantity}));
}

TEST(QueryShapeBeforeRows, ASnapshotHasItsColumnsBeforeItsFirstRow) {
    Fixture fx;
    ob::QueryShape shape;
    const Seen seen = run(fx, "SELECT * FROM 'RB'.'EX' WHERE AT 9999999999999999999", shape);
    ASSERT_GT(seen.results, 0u);
    EXPECT_EQ(seen.columns_at_first, ob::all_query_columns());
}

TEST(QueryShapeBeforeRows, AnAggregateIsMarkedBeforeItsResult) {
    Fixture fx;
    ob::QueryShape shape;
    const Seen seen = run(fx, "SELECT SPREAD(*) FROM 'RB'.'EX'", shape);
    ASSERT_EQ(seen.results, 1u);
    EXPECT_TRUE(seen.aggregate_at_first);
}

// The two ways the server could compose a reply, on the same engine: collected and formatted, or
// built as the rows come. The same bytes, for a scan, a narrowing, a snapshot and an aggregate.
TEST(QueryShapeBeforeRows, TheBuiltReplyIsTheCollectedOnes) {
    Fixture fx;
    for (const std::string& sql : {
             std::string{"SELECT * FROM 'RB'.'EX' WHERE timestamp BETWEEN 0 AND 9999999999999999999"},
             std::string{"SELECT quantity, price, quantity FROM 'RB'.'EX' WHERE timestamp BETWEEN 0 AND "
                         "9999999999999999999 LIMIT 7"},
             std::string{"SELECT * FROM 'RB'.'EX' WHERE AT 9999999999999999999"},
             std::string{"SELECT SPREAD(*), MID_PRICE(*) FROM 'RB'.'EX'"}}) {
        std::vector<ob::QueryResult> rows;
        ob::QueryShape collected_shape;
        ASSERT_TRUE(fx.engine.execute(sql, [&](const ob::QueryResult& r) { rows.push_back(r); },
                                      collected_shape).empty());
        const std::string collected =
            (!rows.empty() && !rows.front().agg_values.empty())
                ? ob::format_agg_response(rows.front().agg_values)
                : ob::format_query_response(rows, collected_shape.columns);

        ob::QueryShape shape;
        ob::QueryResponseBuilder reply(shape);
        ASSERT_TRUE(fx.engine.execute(sql, [&](const ob::QueryResult& r) { reply.add(r); }, shape)
                        .empty());
        EXPECT_EQ(reply.finish(), collected) << sql;
    }
}

// OB-12: the reply built from the engine's batches, against the rows the engine hands over one result
// each and formatted after - the two paths a row answer has - for whole scans, narrowings, repeats,
// conditions the scan applies and a LIMIT that ends inside a batch or exactly at its end.
TEST(QueryShapeBeforeRows, TheReplyFromBatchesIsTheCollectedRowsOnes) {
    Fixture fx;
    // Two more segments, so the scan crosses candidates: 5 000 rows each, more than two batches.
    for (int g = 0; g < 2; ++g) {
        fx.store.set_symbol_exchange("RB", "EX");
        for (uint64_t i = 0; i < 5'000; ++i) {
            ob::SnapshotRow r{};
            r.timestamp_ns = 1'790'000'000'100'000'000ULL + static_cast<uint64_t>(g) * 10'000'000 + i * 1'000;
            r.sequence_number = 100 + static_cast<uint64_t>(g) * 5'000 + i;
            r.side = static_cast<uint8_t>(i % 2);
            r.level_index = static_cast<uint16_t>(i % 7);
            r.price = 9'000 + static_cast<int64_t>(i % 1'000);
            r.quantity = 1 + i % 13;
            r.order_count = static_cast<uint32_t>(1 + i % 3);
            fx.store.append(r);
        }
        ASSERT_TRUE(fx.store.flush_segment().has_value());
    }
    const std::string all = "FROM 'RB'.'EX' WHERE timestamp BETWEEN 0 AND 9999999999999999999";
    for (const std::string& sql : {
             "SELECT * " + all,
             "SELECT timestamp, price, quantity " + all,
             "SELECT quantity, price, quantity, side, side " + all,
             "SELECT * " + all + " AND price BETWEEN 9100 AND 9200",
             "SELECT price, level " + all + " AND side = 1 AND level BETWEEN 2 AND 3",
             "SELECT * " + all + " LIMIT 1",
             "SELECT timestamp, price " + all + " LIMIT 2048",
             "SELECT timestamp, price " + all + " LIMIT 2098",
             "SELECT sequence_number " + all + " AND price < 9050 LIMIT 300",
             std::string{"SELECT * FROM 'RB'.'EX' WHERE timestamp BETWEEN 1790000000100500000 AND "
                         "1790000000110100000"}}) {
        std::vector<ob::QueryResult> rows;
        ob::QueryShape collected_shape;
        ASSERT_TRUE(fx.engine.execute(sql, [&](const ob::QueryResult& r) { rows.push_back(r); },
                                      collected_shape).empty()) << sql;
        const std::string collected = ob::format_query_response(rows, collected_shape.columns);

        ob::QueryShape shape;
        ob::QueryResponseBuilder reply(shape);
        size_t one_at_a_time = 0;
        ASSERT_TRUE(fx.engine.execute(sql, [&](const ob::QueryResult&) { ++one_at_a_time; }, shape,
                                      &reply).empty()) << sql;
        EXPECT_EQ(one_at_a_time, 0u) << sql << ": a row answer's rows came one result at a time";
        EXPECT_EQ(reply.finish(), collected) << sql;
    }
}

// ── On the server ─────────────────────────────────────────────────────────────

// What the server's handler answers a SELECT and a BOOK with, on a real engine, against the rows
// the engine hands over collected and formatted as the handler did before #49's step 3.
TEST(QueryResponseOnTheServer, SelectAndBookAnswerWhatTheirCollectedRowsDid) {
    const fs::path dir = fs::temp_directory_path() /
                         ("ob_reply_server_" + std::to_string(::getpid()) + "_" +
                          std::to_string(g_counter.fetch_add(1)));
    fs::create_directories(dir);
    {
        ob::Engine engine(dir.string(), 1'000'000'000ULL, ob::FsyncPolicy::NONE);
        engine.open();
        for (uint64_t u = 0; u < 4; ++u) {
            ob::DeltaUpdate du{};
            std::strncpy(du.symbol, "RBS", sizeof(du.symbol) - 1);
            std::strncpy(du.exchange, "EX", sizeof(du.exchange) - 1);
            du.sequence_number = u + 1;
            du.timestamp_ns = 1'790'000'000'000'000'000ULL + u * 1'000;
            du.side = u % 2 == 0 ? ob::SIDE_BID : ob::SIDE_ASK;
            du.n_levels = 5;
            std::vector<ob::Level> levels(5);
            for (uint16_t i = 0; i < 5; ++i) {
                levels[i].price = (u % 2 == 0 ? 10'000 - i : 10'010 + i) + static_cast<int64_t>(u);
                levels[i].qty = 10 + i + u;
                levels[i].cnt = 1 + i;
            }
            ASSERT_EQ(engine.apply_delta(du, levels.data()), ob::OB_OK);
        }
        engine.flush_incremental();

        ob::Session session(-1);
        ob::ServerStats stats;

        const std::string sql = "SELECT * FROM 'RBS'.'EX' WHERE timestamp BETWEEN 0 AND 9999999999999999999";
        std::vector<ob::QueryResult> rows;
        ob::QueryShape shape;
        ASSERT_TRUE(engine.execute(sql, [&](const ob::QueryResult& r) { rows.push_back(r); }, shape).empty());
        ASSERT_EQ(rows.size(), 20u);
        EXPECT_EQ(ob::execute_command(ob::parse_command(sql), engine, session, stats, false),
                  ob::format_query_response(rows, shape.columns));

        std::vector<ob::QueryResult> book;
        ASSERT_TRUE(engine.read_book("RBS", "EX", 0, [&](const ob::QueryResult& r) { book.push_back(r); })
                        .empty());
        ASSERT_FALSE(book.empty());
        EXPECT_EQ(ob::execute_command(ob::parse_command("BOOK RBS EX"), engine, session, stats, false),
                  ob::format_query_response(book, ob::all_query_columns()));

        // #257: on a session that compresses, the answer is the LZ4 frame of that text, its length
        // in front, built as the rows came - and the session queues it as it is.
        ob::Session lz4(-1);
        lz4.set_compressed(true);
        const std::string framed = ob::execute_command(ob::parse_command(sql), engine, lz4, stats, false);
        ASSERT_GT(framed.size(), 4u);
        const auto text = ob::lz4_decompress(framed.data() + 4, framed.size() - 4);
        EXPECT_EQ(std::string(text.begin(), text.end()), ob::format_query_response(rows, shape.columns));
        std::string taken = framed;
        ASSERT_EQ(lz4.take_answer(std::move(taken)), ob::Session::Queued::Yes);
        EXPECT_EQ(lz4.pending_output_bytes(), framed.size()) << "the frame was framed again";
        engine.close();
    }
    std::error_code ec;
    fs::remove_all(dir, ec);
}
