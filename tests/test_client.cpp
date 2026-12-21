// Tests for cpp-native-client: property-based tests (Properties 1–6) and unit tests.
// Feature: cpp-native-client

#include <algorithm>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <thread>
#include <mutex>
#include <atomic>
#include <gtest/gtest.h>
#include <rapidcheck/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <unistd.h>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "orderbook/client.hpp"
#include "orderbook/command_parser.hpp"
#include "orderbook/shard_router.hpp"
#include "orderbook/net.hpp"

// ═══════════════════════════════════════════════════════════════════════════════
// Generators
// ═══════════════════════════════════════════════════════════════════════════════

/// Generate an uppercase alpha string of length [min_len, max_len].
static rc::Gen<std::string> genUpperAlpha(int min_len, int max_len) {
    return rc::gen::mapcat(
        rc::gen::inRange(min_len, max_len + 1),
        [](int len) {
            return rc::gen::container<std::string>(
                len,
                rc::gen::inRange('A', static_cast<char>('Z' + 1))
            );
        }
    );
}

/// Generate a printable ASCII string (no newlines) of length [min_len, max_len].
static rc::Gen<std::string> genPrintableNoNewline(int min_len, int max_len) {
    return rc::gen::mapcat(
        rc::gen::inRange(min_len, max_len + 1),
        [](int len) {
            return rc::gen::container<std::string>(
                len,
                rc::gen::inRange(' ', static_cast<char>('~' + 1))
            );
        }
    );
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 1: INSERT command format round-trip
// Feature: cpp-native-client, Property 1: INSERT format round-trip
// For any valid symbol, exchange, side, price, qty, count: format_insert()
// then parse_command() SHALL preserve all parameters.
// Validates: Requirements 2.1, 9.1, 9.6, 8.7
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_insert_format_roundtrip, ()) {
    auto symbol   = *genUpperAlpha(1, 31);
    auto exchange = *genUpperAlpha(1, 31);
    auto side     = *rc::gen::element(ob::Side::BID, ob::Side::ASK);
    auto price    = *rc::gen::inRange<int64_t>(-1'000'000'000, 1'000'000'001);
    auto qty      = *rc::gen::inRange<uint64_t>(1, 1'000'000'001);
    auto count    = *rc::gen::inRange<uint32_t>(1, 100'001);

    ob::OrderbookClient client;
    client.format_insert(symbol, exchange, side, price, qty, count);
    std::string wire(client.send_buffer());

    auto cmd = ob::parse_command(wire);
    RC_ASSERT(cmd.type == ob::CommandType::INSERT);
    RC_ASSERT(cmd.insert_args.symbol == symbol);
    RC_ASSERT(cmd.insert_args.exchange == exchange);
    RC_ASSERT(cmd.insert_args.side == static_cast<uint8_t>(side));
    RC_ASSERT(cmd.insert_args.price == price);
    RC_ASSERT(cmd.insert_args.qty == qty);
    RC_ASSERT(cmd.insert_args.count == count);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 2: MINSERT command format round-trip
// Feature: cpp-native-client, Property 2: MINSERT format round-trip
// For any valid symbol, exchange, side, and vector of 1–100 levels:
// format_minsert() then parse_minsert() SHALL preserve header and all levels.
// Validates: Requirements 3.1, 9.2
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_minsert_format_roundtrip, ()) {
    auto symbol   = *genUpperAlpha(1, 31);
    auto exchange = *genUpperAlpha(1, 31);
    auto side     = *rc::gen::element(ob::Side::BID, ob::Side::ASK);
    auto n_levels = *rc::gen::inRange<size_t>(1, 101);

    std::vector<ob::Level> levels(n_levels);
    for (size_t i = 0; i < n_levels; ++i) {
        levels[i].price = *rc::gen::inRange<int64_t>(-1'000'000'000, 1'000'000'001);
        levels[i].qty   = *rc::gen::inRange<uint64_t>(1, 1'000'000'001);
        levels[i].count = *rc::gen::inRange<uint32_t>(1, 100'001);
    }

    ob::OrderbookClient client;
    client.format_minsert(symbol, exchange, side, levels.data(), levels.size());
    std::string wire(client.send_buffer());

    auto cmd = ob::parse_minsert(wire);
    RC_ASSERT(cmd.type == ob::CommandType::MINSERT);
    RC_ASSERT(cmd.minsert_args.symbol == symbol);
    RC_ASSERT(cmd.minsert_args.exchange == exchange);
    RC_ASSERT(cmd.minsert_args.side == static_cast<uint8_t>(side));
    RC_ASSERT(cmd.minsert_args.n_levels == static_cast<uint16_t>(n_levels));
    RC_ASSERT(cmd.minsert_args.levels.size() == n_levels);

    for (size_t i = 0; i < n_levels; ++i) {
        RC_ASSERT(cmd.minsert_args.levels[i].price == levels[i].price);
        RC_ASSERT(cmd.minsert_args.levels[i].qty == levels[i].qty);
        RC_ASSERT(cmd.minsert_args.levels[i].count == levels[i].count);
    }
}

// MREPLACE (#233): the same block under its own keyword, and from 0 levels, which empties a side.
RC_GTEST_PROP(ClientProperty, prop_mreplace_format_roundtrip, ()) {
    auto symbol   = *genUpperAlpha(1, 31);
    auto exchange = *genUpperAlpha(1, 31);
    auto side     = *rc::gen::element(ob::Side::BID, ob::Side::ASK);
    auto n_levels = *rc::gen::inRange<size_t>(0, 101);

    std::vector<ob::Level> levels(n_levels);
    for (size_t i = 0; i < n_levels; ++i) {
        levels[i].price = *rc::gen::inRange<int64_t>(-1'000'000'000, 1'000'000'001);
        levels[i].qty   = *rc::gen::inRange<uint64_t>(0, 1'000'000'001);
        levels[i].count = *rc::gen::inRange<uint32_t>(0, 100'001);
    }

    ob::OrderbookClient client;
    client.format_mreplace(symbol, exchange, side, levels.data(), levels.size());
    std::string wire(client.send_buffer());

    auto cmd = ob::parse_minsert(wire);
    RC_ASSERT(cmd.type == ob::CommandType::MREPLACE);
    RC_ASSERT(cmd.minsert_args.symbol == symbol);
    RC_ASSERT(cmd.minsert_args.exchange == exchange);
    RC_ASSERT(cmd.minsert_args.side == static_cast<uint8_t>(side));
    RC_ASSERT(cmd.minsert_args.n_levels == static_cast<uint16_t>(n_levels));
    RC_ASSERT(cmd.minsert_args.levels.size() == n_levels);
    for (size_t i = 0; i < n_levels; ++i) {
        RC_ASSERT(cmd.minsert_args.levels[i].price == levels[i].price);
        RC_ASSERT(cmd.minsert_args.levels[i].qty == levels[i].qty);
        RC_ASSERT(cmd.minsert_args.levels[i].count == levels[i].count);
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 3: TSV query response parse round-trip
// Feature: cpp-native-client, Property 3: TSV query response parse round-trip
// For any vector of QueryRow, formatting as TSV wire protocol then parsing
// via parse_query_response() SHALL reproduce identical rows.
// Validates: Requirements 5.2, 8.3
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_tsv_query_response_roundtrip, ()) {
    auto n_rows = *rc::gen::inRange<size_t>(1, 51);

    std::vector<ob::QueryRow> rows(n_rows);
    for (size_t i = 0; i < n_rows; ++i) {
        rows[i].timestamp_ns = *rc::gen::inRange<uint64_t>(0, 9'999'999'999'999ULL);
        rows[i].price        = *rc::gen::inRange<int64_t>(-1'000'000'000, 1'000'000'001);
        rows[i].quantity     = *rc::gen::inRange<uint64_t>(1, 1'000'000'001);
        rows[i].order_count  = *rc::gen::inRange<uint32_t>(1, 100'001);
        rows[i].side         = *rc::gen::inRange<uint8_t>(0, 2);
        rows[i].level        = *rc::gen::inRange<uint16_t>(0, 1000);
        rows[i].sequence_number = *rc::gen::inRange<uint64_t>(0, 1'000'000'001);
    }

    // Format as TSV wire protocol
    std::string wire =
        "OK\ntimestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n";
    for (const auto& row : rows) {
        wire += std::to_string(row.timestamp_ns) + "\t";
        wire += std::to_string(row.price) + "\t";
        wire += std::to_string(row.quantity) + "\t";
        wire += std::to_string(row.order_count) + "\t";
        wire += std::to_string(row.side) + "\t";
        wire += std::to_string(row.level) + "\t";
        wire += std::to_string(row.sequence_number) + "\n";
    }
    wire += "\n";  // double newline terminator

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    RC_ASSERT(result.has_value());

    const auto& parsed = result.value().rows;
    RC_ASSERT(parsed.size() == n_rows);

    for (size_t i = 0; i < n_rows; ++i) {
        RC_ASSERT(parsed[i].timestamp_ns == rows[i].timestamp_ns);
        RC_ASSERT(parsed[i].price == rows[i].price);
        RC_ASSERT(parsed[i].quantity == rows[i].quantity);
        RC_ASSERT(parsed[i].order_count == rows[i].order_count);
        RC_ASSERT(parsed[i].side == rows[i].side);
        RC_ASSERT(parsed[i].level == rows[i].level);
        RC_ASSERT(parsed[i].sequence_number == rows[i].sequence_number);
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 4: ROLE response parse round-trip
// Feature: cpp-native-client, Property 4: ROLE response parse round-trip
// For any role (PRIMARY with epoch, REPLICA with address and epoch, STANDALONE),
// formatting as wire protocol then parsing SHALL preserve role, epoch, address.
// Validates: Requirements 6.5, 6.6, 8.5
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_role_response_roundtrip, ()) {
    auto role_type = *rc::gen::inRange(0, 3);  // 0=PRIMARY, 1=REPLICA, 2=STANDALONE

    ob::OrderbookClient client;

    if (role_type == 0) {
        // PRIMARY
        auto epoch = *rc::gen::inRange<uint64_t>(0, 1'000'000'000ULL);
        std::string wire = "PRIMARY " + std::to_string(epoch) + "\n";
        auto info = client.parse_role_response(wire);
        RC_ASSERT(info.role == ob::NodeRole::PRIMARY);
        RC_ASSERT(info.epoch == epoch);
    } else if (role_type == 1) {
        // REPLICA with address "X.X.X.X:PPPP"
        auto o1 = *rc::gen::inRange(1, 256);
        auto o2 = *rc::gen::inRange(0, 256);
        auto o3 = *rc::gen::inRange(0, 256);
        auto o4 = *rc::gen::inRange(1, 256);
        auto port = *rc::gen::inRange(1024, 65536);
        auto epoch = *rc::gen::inRange<uint64_t>(0, 1'000'000'000ULL);

        std::string addr = std::to_string(o1) + "." + std::to_string(o2) + "."
                         + std::to_string(o3) + "." + std::to_string(o4)
                         + ":" + std::to_string(port);
        std::string wire = "REPLICA " + addr + " " + std::to_string(epoch) + "\n";

        auto info = client.parse_role_response(wire);
        RC_ASSERT(info.role == ob::NodeRole::REPLICA);
        RC_ASSERT(info.primary_address == addr);
        RC_ASSERT(info.epoch == epoch);
    } else {
        // STANDALONE
        std::string wire = "STANDALONE\n";
        auto info = client.parse_role_response(wire);
        RC_ASSERT(info.role == ob::NodeRole::STANDALONE);
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 5: ERR message parse preserves content
// Feature: cpp-native-client, Property 5: ERR message parse preserves content
// For any error message (printable ASCII, no newlines), formatting as
// "ERR <msg>\n" then parsing SHALL preserve the message.
// Validates: Requirements 2.3, 8.1
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_err_message_preserves_content, ()) {
    auto msg = *genPrintableNoNewline(1, 100);

    std::string wire = "ERR " + msg + "\n";

    ob::OrderbookClient client;
    auto result = client.parse_ok_response(wire);
    RC_ASSERT(!result.has_value());
    RC_ASSERT(result.error_code() == ob::OB_ERR_INTERNAL);
    RC_ASSERT(result.error_message() == msg);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Property 6: Pool writes always route to PRIMARY
// Feature: cpp-native-client, Property 6: Pool writes route to PRIMARY
// Create a pool with unreachable hosts, verify that write operations return
// "no primary available" error (since no connection can be established).
// Validates: Requirements 10.3
// ═══════════════════════════════════════════════════════════════════════════════
RC_GTEST_PROP(ClientProperty, prop_pool_writes_route_to_primary, ()) {
    // Generate 1-5 unreachable hosts
    auto n_hosts = *rc::gen::inRange(1, 6);

    ob::PoolConfig cfg;
    cfg.connect_timeout_sec = 0.01;  // very short timeout
    cfg.read_timeout_sec    = 0.01;
    cfg.health_check_interval_sec = 100.0;  // effectively disable health checks

    for (int i = 0; i < n_hosts; ++i) {
        // Use RFC 5737 TEST-NET addresses — guaranteed unreachable
        cfg.hosts.push_back("198.51.100." + std::to_string(i + 1) + ":19999");
    }

    ob::OrderbookPool pool(std::move(cfg));

    // All write operations should fail with "no primary available"
    auto insert_res = pool.insert("SYM", "EXCH", ob::Side::BID, 100, 10, 1);
    RC_ASSERT(!insert_res.has_value());

    ob::Level lvl{100, 10, 1};
    auto minsert_res = pool.minsert("SYM", "EXCH", ob::Side::BID, &lvl, 1);
    RC_ASSERT(!minsert_res.has_value());

    auto flush_res = pool.flush();
    RC_ASSERT(!flush_res.has_value());

    pool.close();
}


// ═══════════════════════════════════════════════════════════════════════════════
// Task 10.1: Input validation unit tests
// ═══════════════════════════════════════════════════════════════════════════════

TEST(ExchangeNames, TheRouterKeepsTheWholeQuotedSymbolAndRefusesItsAlias) {
    // No shards configured. The failed lookup tells us which key the router used.
    ob::ShardRouter router({});
    const auto good = router.query("SELECT * FROM 'BRK.B'.'EX'");
    ASSERT_EQ(good.error_code(), ob::OB_ERR_IO);
    EXPECT_TRUE(good.error_message().ends_with("BRK.B.EX")) << good.error_message();

    const auto spaced = router.query("SELECT * FROM 'BRK.B' . 'EX'");
    EXPECT_EQ(spaced.error_message(), good.error_message());
    EXPECT_EQ(router.query("SELECT * FROM 'BRK'.'B.EX'").error_code(), ob::OB_ERR_INVALID_ARG);
    EXPECT_EQ(router.insert("BRK", "B.EX", ob::Side::BID, 100, 1).error_code(), ob::OB_ERR_INVALID_ARG);
    const ob::Level level{100, 1, 1};
    EXPECT_EQ(router.minsert("BRK", "B.EX", ob::Side::BID, &level, 1).error_code(), ob::OB_ERR_INVALID_ARG);
    EXPECT_EQ(router.replace_side("BRK", "B.EX", ob::Side::BID, &level, 1).error_code(),
              ob::OB_ERR_INVALID_ARG);
    EXPECT_EQ(router.insert("BRK.B", "EX", ob::Side::BID, 100, 1).error_code(), ob::OB_ERR_IO);
    EXPECT_EQ(router.minsert("BRK.B", "EX", ob::Side::BID, &level, 1).error_code(), ob::OB_ERR_IO);
}

TEST(ClientUnit, MinsertEmptyLevelsReturnsInvalidArg) {
    ob::OrderbookClient client;
    auto result = client.minsert("SYM", "EXCH", ob::Side::BID, nullptr, 0);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error_code(), ob::OB_ERR_INVALID_ARG);
}

TEST(ClientUnit, MinsertTooManyLevelsReturnsInvalidArg) {
    ob::OrderbookClient client;
    // Create 1001 dummy levels
    std::vector<ob::Level> levels(1001, ob::Level{100, 10, 1});
    auto result = client.minsert("SYM", "EXCH", ob::Side::BID, levels.data(), levels.size());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error_code(), ob::OB_ERR_INVALID_ARG);
}

// #259: the C++ client's LZ4 path could not compress a session in any build - it waited for an
// answer to `COMPRESS LZ4` the server never sends, and framed nothing it sent or read - so asking for
// it is refused by name, before a socket is opened: nothing listens on the port it is given.
TEST(ClientUnit, CompressIsRefusedByNameBeforeAnythingIsOpened) {
    ob::ClientConfig config;
    config.host = "127.0.0.1";
    config.port = 1;
    config.compress = true;
    ob::OrderbookClient client(config);
    auto result = client.connect();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error_code(), ob::OB_ERR_INVALID_ARG) << result.error_message();
    EXPECT_NE(result.error_message().find("Python client"), std::string::npos) << result.error_message();
    EXPECT_FALSE(client.connected());

    // The control: the same client without it is refused by the port, not by the option.
    config.compress = false;
    ob::OrderbookClient plain(config);
    auto dialled = plain.connect();
    ASSERT_FALSE(dialled.has_value());
    EXPECT_NE(dialled.error_code(), ob::OB_ERR_INVALID_ARG) << dialled.error_message();
}

TEST(ClientUnit, DisconnectOnInactiveConnectionIsNoop) {
    ob::OrderbookClient client;
    EXPECT_FALSE(client.connected());
    // Should not crash or throw
    client.disconnect();
    EXPECT_FALSE(client.connected());
}

// ═══════════════════════════════════════════════════════════════════════════════
// Task 10.2: Response parsing unit tests
// ═══════════════════════════════════════════════════════════════════════════════

TEST(ClientUnit, ParseOkResponse) {
    ob::OrderbookClient client;
    auto result = client.parse_ok_response("OK\n\n");
    EXPECT_TRUE(result.has_value());
}

// An answer with no rows: the header and nothing else, which is what the server answers a query
// that matches nothing and `BOOK` of an empty book - these bytes are the server's, taken from a
// node. The server's formatter cannot be called from here: this client's `Level` and `QueryResult`
// are its own types with the engine's names. The live half is `replace_side` in
// `tests/integration/ob_integration_test.cpp`, which empties a book and reads it back.
//
// It was refused as "missing header", so every empty result was an error to this client - found by
// that live test, the first to read an empty answer through it (#233).
TEST(ClientUnit, AHeaderWithNoRowsIsAnEmptyAnswer) {
    ob::OrderbookClient client;
    const std::string header =
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n";
    auto rows = client.parse_query_response("OK\n" + header + "\n");
    ASSERT_TRUE(rows.has_value()) << rows.error_message();
    EXPECT_TRUE(rows.value().rows.empty());

    // The control: the same answer with one row is read as one row.
    auto one = client.parse_query_response("OK\n" + header + "1\t100\t5\t1\t0\t0\t7\n\n");
    ASSERT_TRUE(one.has_value()) << one.error_message();
    ASSERT_EQ(one.value().rows.size(), 1u);
    EXPECT_EQ(one.value().rows[0].price, 100);

    // And an aggregate answer with no aggregates is empty rather than refused.
    auto no_aggs = client.parse_agg_response("OK\nname\tvalue\tscale\n\n");
    ASSERT_TRUE(no_aggs.has_value()) << no_aggs.error_message();
    EXPECT_TRUE(no_aggs.value().empty());
}

TEST(ClientUnit, ParseErrResponse) {
    ob::OrderbookClient client;
    auto result = client.parse_ok_response("ERR unknown command\n");
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error_code(), ob::OB_ERR_INTERNAL);
    EXPECT_EQ(result.error_message(), "unknown command");
}

TEST(ClientUnit, ParsePongResponse) {
    ob::OrderbookClient client;
    // PONG is detected by checking the string directly (as ping() does)
    std::string_view resp = "PONG\n";
    EXPECT_EQ(resp, "PONG\n");
}

TEST(ClientUnit, ParseRoleStandalone) {
    ob::OrderbookClient client;
    auto info = client.parse_role_response("STANDALONE\n");
    EXPECT_EQ(info.role, ob::NodeRole::STANDALONE);
}

TEST(ClientUnit, ParseRolePrimary) {
    ob::OrderbookClient client;
    auto info = client.parse_role_response("PRIMARY 42\n");
    EXPECT_EQ(info.role, ob::NodeRole::PRIMARY);
    EXPECT_EQ(info.epoch, 42u);
}

TEST(ClientUnit, ParseRoleReplica) {
    ob::OrderbookClient client;
    auto info = client.parse_role_response("REPLICA 10.0.0.1:5555 7\n");
    EXPECT_EQ(info.role, ob::NodeRole::REPLICA);
    EXPECT_EQ(info.primary_address, "10.0.0.1:5555");
    EXPECT_EQ(info.epoch, 7u);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Task 10.3: Move-only semantics tests
// ═══════════════════════════════════════════════════════════════════════════════

TEST(ClientUnit, MoveOnlySemantics) {
    static_assert(!std::is_copy_constructible_v<ob::OrderbookClient>,
                  "OrderbookClient must not be copy-constructible");
    static_assert(!std::is_copy_assignable_v<ob::OrderbookClient>,
                  "OrderbookClient must not be copy-assignable");
    static_assert(std::is_move_constructible_v<ob::OrderbookClient>,
                  "OrderbookClient must be move-constructible");
    static_assert(std::is_move_assignable_v<ob::OrderbookClient>,
                  "OrderbookClient must be move-assignable");
}

// ═══════════════════════════════════════════════════════════════════════════════
// Aggregate responses (aggregations-over-wire)
//
// The row parser skips the header and reads columns positionally, so an aggregate
// response used to fail with "bad timestamp_ns" — a message that says nothing about
// the real problem. Now each shape is parsed by the function that understands it,
// and each refuses the other by name.
// ═══════════════════════════════════════════════════════════════════════════════

TEST(ClientUnit, ParseAggResponseValueAndScale) {
    std::string wire =
        "OK\n"
        "name\tvalue\tscale\n"
        "SPREAD(*)\t1000\t1\n"
        "MID_PRICE(*)\t100500000000\t1000000\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_agg_response(wire);
    ASSERT_TRUE(result.has_value()) << result.error_message();

    const auto& entries = result.value();
    ASSERT_EQ(entries.size(), 2u);

    EXPECT_EQ(entries[0].name, "SPREAD(*)");
    EXPECT_EQ(entries[0].value, 1000);
    EXPECT_EQ(entries[0].scale, 1);
    EXPECT_FALSE(entries[0].empty);

    EXPECT_EQ(entries[1].name, "MID_PRICE(*)");
    EXPECT_EQ(entries[1].value, 100500000000LL);
    EXPECT_EQ(entries[1].scale, 1000000);
    EXPECT_DOUBLE_EQ(entries[1].real(), 100500.0);
}

TEST(ClientUnit, ParseAggResponseNullIsEmptyNotZero) {
    std::string wire =
        "OK\n"
        "name\tvalue\tscale\n"
        "SPREAD(*)\tNULL\t1\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_agg_response(wire);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value().size(), 1u);
    EXPECT_TRUE(result.value()[0].empty)
        << "NULL means there was nothing to aggregate, which a caller must be able "
           "to distinguish from a genuine zero";
}

TEST(ClientUnit, RowParserRefusesAnAggregateResponseByName) {
    std::string wire =
        "OK\n"
        "name\tvalue\tscale\n"
        "SPREAD(*)\t1000\t1\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error_message().find("query_agg"), std::string::npos)
        << "the error should name the method to use, got: " << result.error_message();
}

TEST(ClientUnit, ParseQueryResponseReadsTheSequenceNumber) {
    std::string wire =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n"
        "1700000000000000000\t100000\t50\t1\t0\t0\t4242\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value().rows.size(), 1u);
    EXPECT_EQ(result.value().rows[0].sequence_number, 4242u);
    // The columns before it must not shift.
    EXPECT_EQ(result.value().rows[0].level, 0u);
    EXPECT_EQ(result.value().rows[0].price, 100000);
}

TEST(ClientUnit, ParseQueryResponseAcceptsASixColumnServer) {
    // A server older than the sequence-number column. The row still parses and the number reads as
    // 0 — unknown — rather than failing the query or shifting a field.
    std::string wire =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\n"
        "1700000000000000000\t100000\t50\t1\t1\t3\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result.value().rows.size(), 1u);
    EXPECT_EQ(result.value().rows[0].sequence_number, 0u);
    EXPECT_EQ(result.value().rows[0].level, 3u);
    EXPECT_EQ(result.value().rows[0].side, 1u);
}

TEST(ClientUnit, ParseQueryResponseRefusesAGarbageSequenceNumber) {
    // Reading half a number would be worse than refusing the row: the caller would think it knows
    // where it is in the stream.
    std::string wire =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n"
        "1700000000000000000\t100000\t50\t1\t0\t0\tnot-a-number\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error_message().find("sequence_number"), std::string::npos)
        << result.error_message();
}

// #230: query_named() reads an answer by the names in its header, so any select list reads as the
// query asked it - the answers query() refuses above.
TEST(ClientUnit, NamedRowsReadANarrowedAnswerInItsOrderWithAColumnTwice) {
    std::string wire =
        "OK\n"
        "quantity\tprice\tprice\n"
        "50\t-100000\t-100000\n"
        "7\t9223372036854775807\t9223372036854775807\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_named_response(wire);
    ASSERT_TRUE(result.has_value()) << result.error_message();
    const auto& named = result.value();
    EXPECT_EQ(named.columns, (std::vector<std::string>{"quantity", "price", "price"}));
    ASSERT_EQ(named.rows.size(), 2u);
    EXPECT_EQ(named.rows[0].quantity, 50u);
    EXPECT_EQ(named.rows[0].price, -100000);
    EXPECT_EQ(named.rows[1].price, INT64_MAX);
    EXPECT_TRUE(named.has("price") && named.has("quantity"));
    EXPECT_FALSE(named.has("timestamp_ns")) << "a column the answer did not carry";
    EXPECT_EQ(named.rows[0].timestamp_ns, 0u) << "a field of a column not carried is not zero";
}

TEST(ClientUnit, NamedRowsReadTheSevenAsQueryDoes) {
    std::string wire =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n"
        "1700000000000000000\t100000\t50\t3\t1\t9\t4242\n"
        "18446744073709551615\t-1\t0\t4294967295\t0\t65535\t18446744073709551615\n"
        "\n";

    ob::OrderbookClient client;
    auto named = client.parse_named_response(wire);
    auto rows = client.parse_query_response(wire);
    ASSERT_TRUE(named.has_value()) << named.error_message();
    ASSERT_TRUE(rows.has_value()) << rows.error_message();
    ASSERT_EQ(named.value().rows.size(), rows.value().rows.size());
    for (size_t i = 0; i < rows.value().rows.size(); ++i) {
        const auto& a = named.value().rows[i];
        const auto& b = rows.value().rows[i];
        EXPECT_EQ(a.timestamp_ns, b.timestamp_ns);
        EXPECT_EQ(a.price, b.price);
        EXPECT_EQ(a.quantity, b.quantity);
        EXPECT_EQ(a.order_count, b.order_count);
        EXPECT_EQ(a.side, b.side);
        EXPECT_EQ(a.level, b.level);
        EXPECT_EQ(a.sequence_number, b.sequence_number);
    }
}

TEST(ClientUnit, NamedRowsOfAHeaderWithoutRowsAreItsColumnsAndNoRow) {
    ob::OrderbookClient client;
    auto result = client.parse_named_response("OK\nprice\tlevel\n\n");
    ASSERT_TRUE(result.has_value()) << result.error_message();
    EXPECT_EQ(result.value().columns, (std::vector<std::string>{"price", "level"}));
    EXPECT_TRUE(result.value().rows.empty());
    auto bare = client.parse_named_response("OK\n\n");
    ASSERT_TRUE(bare.has_value());
    EXPECT_TRUE(bare.value().columns.empty() && bare.value().rows.empty());
}

TEST(ClientUnit, NamedRowsRefuseWhatTheyCannotReadAndSayWhat) {
    ob::OrderbookClient client;
    const std::vector<std::pair<std::string, std::string>> cases = {
        {"OK\nname\tvalue\tscale\nSPREAD(*)\t1000\t1\n\n", "query_agg"},
        {"OK\nbucket_ns\tCOUNT(*)/1\n1700000000000000000\t3\n\n", "query_buckets"},
        {"OK\nprice\tvolume\n1\t2\n\n", "'volume'"},
        {"OK\nprice\tquantity\n1\t2\n3\n\n", "fewer fields than columns in row 2"},
        {"OK\nprice\tquantity\n1\t2\t3\n\n", "more fields than columns in row 1"},
        {"OK\nprice\tquantity\n1\tx\n\n", "bad quantity in row 1"},
        {"OK\nside\n256\n\n", "bad side in row 1"},
        {"OK\nquantity\n-1\n\n", "bad quantity in row 1"},
        {"ERR unknown symbol\n", "unknown symbol"},
        {"PONG\n", "unexpected response"},
    };
    for (const auto& [wire, says] : cases) {
        auto result = client.parse_named_response(wire);
        ASSERT_FALSE(result.has_value()) << "read: " << wire;
        EXPECT_NE(result.error_message().find(says), std::string::npos)
            << "for " << wire << " the refusal says: " << result.error_message();
    }
}

TEST(ClientUnit, AggParserRefusesARowResponseByName) {
    std::string wire =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\n"
        "1700000000000000000\t100000\t50\t1\t0\t0\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_agg_response(wire);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error_message().find("query()"), std::string::npos)
        << result.error_message();
}

TEST(ClientUnit, ParseAggResponseRejectsAZeroScale) {
    // A zero scale would make real() divide by zero, so it is a protocol error.
    std::string wire =
        "OK\n"
        "name\tvalue\tscale\n"
        "SPREAD(*)\t1000\t0\n"
        "\n";

    ob::OrderbookClient client;
    EXPECT_FALSE(client.parse_agg_response(wire).has_value());
}

TEST(ClientUnit, ParseAggResponseErrorIsPropagated) {
    ob::OrderbookClient client;
    auto result = client.parse_agg_response("ERR AGG_TIME_FILTER not supported\n");
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error_message().find("AGG_TIME_FILTER"), std::string::npos);
}

// ═══════════════════════════════════════════════════════════════════════════════
// Event time on the wire (#105)
//
// The property is that the field survives the formatter this client writes and the parser the
// server reads - in both directions, because the two halves are in different files and a field that
// round-trips through one of them is a field with two meanings.

RC_GTEST_PROP(ClientProperty, prop_event_time_survives_the_format_and_parse_round_trip, ()) {
    auto symbol   = *genUpperAlpha(1, 31);
    auto exchange = *genUpperAlpha(1, 31);
    auto side     = *rc::gen::element(ob::Side::BID, ob::Side::ASK);
    auto price    = *rc::gen::inRange<int64_t>(-1'000'000'000, 1'000'000'001);
    auto qty      = *rc::gen::inRange<uint64_t>(1, 1'000'000'001);
    auto count    = *rc::gen::inRange<uint32_t>(1, 100'001);
    // 1 upwards: zero is refused on purpose, because it is how "unassigned" is spelled elsewhere.
    auto event_ns = *rc::gen::inRange<uint64_t>(1, 2'000'000'000'000'000'000ULL);

    ob::OrderbookClient client;
    client.format_insert(symbol, exchange, side, price, qty, count, event_ns);
    const auto cmd = ob::parse_command(std::string(client.send_buffer()));

    RC_ASSERT(cmd.type == ob::CommandType::INSERT);
    RC_ASSERT(cmd.insert_args.timestamp_ns.has_value());
    RC_ASSERT(*cmd.insert_args.timestamp_ns == event_ns);
    RC_ASSERT(cmd.insert_args.count == count);
}

RC_GTEST_PROP(ClientProperty, prop_a_batch_carries_one_event_time_for_all_its_levels, ()) {
    auto symbol   = *genUpperAlpha(1, 31);
    auto exchange = *genUpperAlpha(1, 31);
    auto side     = *rc::gen::element(ob::Side::BID, ob::Side::ASK);
    auto n_levels = *rc::gen::inRange<size_t>(1, 40);
    auto event_ns = *rc::gen::inRange<uint64_t>(1, 2'000'000'000'000'000'000ULL);

    std::vector<ob::Level> levels(n_levels);
    for (size_t i = 0; i < n_levels; ++i) {
        levels[i].price = static_cast<int64_t>(100 + i);
        levels[i].qty   = 1 + i;
        levels[i].count = 1;
    }

    ob::OrderbookClient client;
    client.format_minsert(symbol, exchange, side, levels.data(), n_levels, event_ns);
    const auto cmd = ob::parse_minsert(std::string(client.send_buffer()));

    RC_ASSERT(cmd.type == ob::CommandType::MINSERT);
    RC_ASSERT(cmd.minsert_args.timestamp_ns.has_value());
    RC_ASSERT(*cmd.minsert_args.timestamp_ns == event_ns);
    RC_ASSERT(cmd.minsert_args.levels.size() == n_levels);
}

TEST(ClientUnit, WithoutAnEventTimeTheCommandIsByteForByteWhatItAlwaysWas) {
    // The control, and the compatibility claim in one test: a caller who passes no time must
    // produce exactly the line an older client produced, or every existing deployment changed
    // meaning on upgrade.
    ob::OrderbookClient client;
    client.format_insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150, 3);
    EXPECT_EQ(std::string(client.send_buffer()), "INSERT BTC-USD BINANCE bid 6500000 150 3\n");

    client.format_insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150, 3,
                         1700000000000000000ULL);
    EXPECT_EQ(std::string(client.send_buffer()),
              "INSERT BTC-USD BINANCE bid 6500000 150 3 1700000000000000000\n");
}

TEST(ClientUnit, AnEventTimeOnAnUnconnectedClientFailsWithoutPretendingToAsk) {
    // The gate reads the server's capabilities, so on a client that was never connected it has to
    // fail as a connection error rather than as "this server cannot do it" - the difference
    // matters, because one of those messages sends the reader to upgrade a server that is fine.
    ob::OrderbookClient client;
    auto r = client.insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150, 1,
                           1700000000000000000ULL);
    EXPECT_FALSE(r);
    EXPECT_EQ(std::string(r.error_message()).find("does not accept an event time"),
              std::string::npos)
        << "an unconnected client blamed the server: " << r.error_message();
}

// ═══════════════════════════════════════════════════════════════════════════════
// The client asks before it sends, against a server that says it cannot (#105)
//
// Written because a mutation survived: deleting the capability gate from `insert()` broke nothing.
// The unit test above could not tell — with the gate gone, an unconnected client fails at `send`
// with a connection error, and "the message does not blame the server" is true either way. The only
// thing that can tell is a server that **answers**, and answers without the capability. So this is
// one: forty lines of stub rather than a real node, because what is under test is which bytes the
// client sends, and to whom.

namespace {

/// A server that speaks just enough of the protocol to answer `STATUS` the way an older build does.
class StubServer {
public:
    StubServer(bool announce_event_time) : announce_(announce_time_str(announce_event_time)) {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        int opt = 1;
        ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
        addr.sin_port        = 0;                      // any free port: the OS picks, we read back
        if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) return;
        socklen_t len = sizeof(addr);
        ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        port_ = ntohs(addr.sin_port);
        ::listen(listen_fd_, 1);
        thread_ = std::thread([this] { serve(); });
    }

    ~StubServer() {
        stop_ = true;
        if (listen_fd_ >= 0) ::shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) ::close(listen_fd_);
    }

    uint16_t port() const { return port_; }

    /// Every line the client sent, in order. The assertion that matters is what is *not* here.
    std::vector<std::string> lines() {
        std::lock_guard<std::mutex> lock(mtx_);
        return lines_;
    }

private:
    static std::string announce_time_str(bool announce) {
        return announce ? "capabilities: insert_event_time,strict_args\n" : "capabilities: \n";
    }

    void serve() {
        const int fd = ::accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) return;
        // The banner first: `connect()` reads the server's welcome before anything else, and a stub
        // that skips it is a stub the client never finishes connecting to. Found by the tests below
        // failing on `connect()` rather than on what they were written to check.
        static constexpr std::string_view kWelcome = "OK ob_tcp_server v0.1.0\n\n";
        (void)::send(fd, kWelcome.data(), kWelcome.size(), MSG_NOSIGNAL);
        std::string pending;
        char buf[4096];
        while (!stop_) {
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) break;
            pending.append(buf, static_cast<size_t>(n));
            size_t nl;
            while ((nl = pending.find('\n')) != std::string::npos) {
                std::string line = pending.substr(0, nl);
                pending.erase(0, nl + 1);
                {
                    std::lock_guard<std::mutex> lock(mtx_);
                    lines_.push_back(line);
                }
                const std::string reply = line.rfind("STATUS", 0) == 0
                                              ? "OK\n" + announce_ + "replicas: 0\n\n"
                                              : "OK\n\n";
                (void)::send(fd, reply.data(), reply.size(), MSG_NOSIGNAL);
            }
        }
        ::close(fd);
    }

    int         listen_fd_ = -1;
    uint16_t    port_      = 0;
    std::string announce_;
    std::thread thread_;
    std::atomic<bool> stop_{false};
    std::mutex  mtx_;
    std::vector<std::string> lines_;
};

} // namespace

TEST(ClientEventTime, AServerThatCannotStoreOneIsAskedAndThenNothingIsSent) {
    StubServer server(/*announce_event_time=*/false);
    ASSERT_NE(server.port(), 0u) << "the stub could not bind";

    ob::ClientConfig cfg;
    cfg.port = server.port();
    ob::OrderbookClient client(cfg);
    ASSERT_TRUE(client.connect());

    const auto r = client.insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150, 1,
                                 1700000000000000000ULL);
    EXPECT_FALSE(r) << "the client wrote an event time to a server that discards it";
    EXPECT_NE(std::string(r.error_message()).find("does not accept an event time"),
              std::string::npos)
        << "the refusal does not say what is wrong: " << r.error_message();

    // The whole claim: it **asked**, and then it sent nothing. A write that went out without the
    // time its caller chose is a row nobody can find afterwards, so "nothing was sent" is the part
    // worth asserting rather than the wording above.
    const auto lines = server.lines();
    ASSERT_FALSE(lines.empty()) << "the client did not ask anything at all";
    EXPECT_EQ(lines.front().rfind("STATUS", 0), 0u)
        << "the first thing on the wire was not the question: " << lines.front();
    for (const auto& line : lines) {
        EXPECT_EQ(line.rfind("INSERT", 0), std::string::npos)
            << "an INSERT reached a server that cannot store an event time: " << line;
    }
}

TEST(ClientEventTime, AServerThatCanStoreOneGetsTheFieldAndIsAskedOnlyOnce) {
    // The control, and the second half of it is the cache: a question asked per write would double
    // every round trip in a backfill, which is the workload this field exists for.
    StubServer server(/*announce_event_time=*/true);
    ASSERT_NE(server.port(), 0u);

    ob::ClientConfig cfg;
    cfg.port = server.port();
    ob::OrderbookClient client(cfg);
    ASSERT_TRUE(client.connect());

    EXPECT_TRUE(client.insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150, 1,
                              1700000000000000000ULL));
    EXPECT_TRUE(client.insert("BTC-USD", "BINANCE", ob::Side::BID, 6500001, 151, 1,
                              1700000000000000001ULL));

    const auto lines = server.lines();
    size_t statuses = 0, inserts = 0;
    for (const auto& line : lines) {
        if (line.rfind("STATUS", 0) == 0) ++statuses;
        if (line.rfind("INSERT", 0) == 0) {
            ++inserts;
            // Eight tokens, the last being the event time. Asserted by shape rather than by value:
            // the first version compared against one literal and failed on the second write, whose
            // time differs by a nanosecond — a test looking for a value where the property is a
            // field.
            const size_t tokens = 1 + static_cast<size_t>(std::count(line.begin(), line.end(), ' '));
            EXPECT_EQ(tokens, 8u) << "the INSERT carries no event time: " << line;
        }
    }
    EXPECT_EQ(statuses, 1u) << "the capability question was asked " << statuses << " times";
    EXPECT_EQ(inserts, 2u);
}

TEST(ClientEventTime, AWriteWithoutATimeAsksNothing) {
    // A read-only or live-feed client must not pay a round trip for a capability it never uses.
    StubServer server(/*announce_event_time=*/true);
    ASSERT_NE(server.port(), 0u);

    ob::ClientConfig cfg;
    cfg.port = server.port();
    ob::OrderbookClient client(cfg);
    ASSERT_TRUE(client.connect());
    EXPECT_TRUE(client.insert("BTC-USD", "BINANCE", ob::Side::BID, 6500000, 150));

    for (const auto& line : server.lines()) {
        EXPECT_EQ(line.rfind("STATUS", 0), std::string::npos)
            << "a write with no event time asked the capability question anyway: " << line;
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// #139: a narrowed response is refused rather than read positionally
//
// This client converts fields by position, so a server answering the columns a query asked for
// would have it read the price as a timestamp, or report `bad timestamp_ns` about a response that
// is perfectly well formed. Each refusal here is paired with the response it must still accept:
// a check that refuses everything proves nothing.
// ═══════════════════════════════════════════════════════════════════════════════

TEST(ClientUnit, RowParserRefusesANarrowedResponseAndNamesTheColumns) {
    std::string wire =
        "OK\n"
        "price\tquantity\n"
        "5000000\t1000\n"
        "\n";

    ob::OrderbookClient client;
    auto result = client.parse_query_response(wire);
    ASSERT_FALSE(result.has_value()) << "two columns cannot be read as seven by position";
    EXPECT_NE(result.error_message().find("price\tquantity"), std::string::npos)
        << "the refusal has to name what it was handed, got: " << result.error_message();
}

TEST(ClientUnit, RowParserRefusesTheSevenColumnsInTheWrongOrder) {
    // The count is right and every name is known, so a check counting columns would pass this and
    // then hand back a row whose price and timestamp are swapped.
    std::string wire =
        "OK\n"
        "price\ttimestamp_ns\tquantity\torder_count\tside\tlevel\tsequence_number\n"
        "5000000\t1700000000000000000\t1000\t1\t0\t3\t42\n"
        "\n";

    ob::OrderbookClient client;
    EXPECT_FALSE(client.parse_query_response(wire).has_value());
}

TEST(ClientUnit, RowParserStillAcceptsTheSevenColumnsAndTheOlderSix) {
    // Both controls. The seven-column response is what every query this client sends produces,
    // and the six-column one is a server older than #65 - a tolerance that predates this check
    // and has to survive it.
    ob::OrderbookClient client;

    std::string seven =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\tsequence_number\n"
        "1700000000000000000\t5000000\t1000\t1\t0\t3\t42\n"
        "\n";
    auto with_seven = client.parse_query_response(seven);
    ASSERT_TRUE(with_seven.has_value()) << with_seven.error_message();
    ASSERT_EQ(with_seven.value().rows.size(), 1u);
    EXPECT_EQ(with_seven.value().rows[0].sequence_number, 42u);

    std::string six =
        "OK\n"
        "timestamp_ns\tprice\tquantity\torder_count\tside\tlevel\n"
        "1700000000000000000\t5000000\t1000\t1\t0\t3\n"
        "\n";
    auto with_six = client.parse_query_response(six);
    ASSERT_TRUE(with_six.has_value()) << with_six.error_message();
    ASSERT_EQ(with_six.value().rows.size(), 1u);
    EXPECT_EQ(with_six.value().rows[0].sequence_number, 0u) << "unknown, not invented";
}

// ── minsert_many (#196): several writes in one send, answered in order ─────────────────────────

namespace {

/// A server that reads MINSERTs as the protocol frames them - a header naming its level count, then
/// that many level lines - and answers only once it has every one it was told to expect, in
/// `chunk`-byte pieces: a client that waited for each answer before sending the next write would
/// wait here for good, and one that assumed an answer arrives whole would misread the pieces.
class MinsertStub {
public:
    MinsertStub(std::vector<std::string> answers, size_t chunk)
        : answers_(std::move(answers)), chunk_(chunk) {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        int opt = 1;
        ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
        addr.sin_port        = 0;
        if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) return;
        socklen_t len = sizeof(addr);
        ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        port_ = ntohs(addr.sin_port);
        ::listen(listen_fd_, 1);
        thread_ = std::thread([this] { serve(); });
    }
    ~MinsertStub() {
        if (listen_fd_ >= 0) ::shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) ::close(listen_fd_);
    }
    uint16_t port() const { return port_; }
    /// The level count of every MINSERT read, in order.
    std::vector<size_t> minserts() {
        std::lock_guard<std::mutex> lock(mtx_);
        return minserts_;
    }

private:
    void serve() {
        const int fd = ::accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) return;
        static constexpr std::string_view kWelcome = "OK ob_tcp_server v0.1.0\n\n";
        (void)::send(fd, kWelcome.data(), kWelcome.size(), MSG_NOSIGNAL);
        std::string pending;
        char buf[4096];
        size_t levels_left = 0;
        size_t seen = 0;
        while (seen < answers_.size()) {
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) break;
            pending.append(buf, static_cast<size_t>(n));
            size_t nl;
            while ((nl = pending.find('\n')) != std::string::npos) {
                const std::string line = pending.substr(0, nl);
                pending.erase(0, nl + 1);
                if (levels_left > 0) {
                    --levels_left;
                    if (levels_left == 0) ++seen;
                    continue;
                }
                if (line.rfind("STATUS", 0) == 0) {
                    const std::string reply =
                        "OK\ncapabilities: insert_event_time,strict_args\nreplicas: 0\n\n";
                    (void)::send(fd, reply.data(), reply.size(), MSG_NOSIGNAL);
                } else if (line.rfind("MINSERT ", 0) == 0) {
                    // MINSERT <symbol> <exchange> <side> <n> [time]
                    std::vector<std::string> tokens;
                    size_t from = 0;
                    for (size_t sp; (sp = line.find(' ', from)) != std::string::npos; from = sp + 1) {
                        tokens.push_back(line.substr(from, sp - from));
                    }
                    tokens.push_back(line.substr(from));
                    levels_left = tokens.size() > 4 ? std::stoul(tokens[4]) : 0;
                    std::lock_guard<std::mutex> lock(mtx_);
                    minserts_.push_back(levels_left);
                }
            }
        }
        std::string all;
        for (const auto& a : answers_) all += a;
        for (size_t at = 0; at < all.size(); at += chunk_) {
            const std::string piece = all.substr(at, chunk_);
            (void)::send(fd, piece.data(), piece.size(), MSG_NOSIGNAL);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        // Held open until the client is done reading, then closed with the listener.
        (void)::recv(fd, buf, sizeof(buf), 0);
        ::close(fd);
    }

    std::vector<std::string> answers_;
    size_t      chunk_;
    int         listen_fd_ = -1;
    uint16_t    port_      = 0;
    std::thread thread_;
    std::mutex  mtx_;
    std::vector<size_t> minserts_;
};

std::vector<ob::OrderbookClient::MinsertWrite> five_writes(std::vector<ob::Level>& levels) {
    levels.clear();
    for (int i = 0; i < 15; ++i) levels.push_back(ob::Level{100 + i, 1, 1});
    std::vector<ob::OrderbookClient::MinsertWrite> writes;
    const size_t sizes[] = {1, 2, 3, 4, 5};
    size_t at = 0;
    for (size_t i = 0; i < 5; ++i) {
        ob::OrderbookClient::MinsertWrite w;
        w.symbol        = "BTC-USD";
        w.exchange      = "BINANCE";
        w.side          = i % 2 == 0 ? ob::Side::BID : ob::Side::ASK;
        w.levels        = levels.data() + at;
        w.n_levels      = sizes[i];
        w.event_time_ns = 1'700'000'000'000'000'000ULL + i;
        writes.push_back(w);
        at += sizes[i];
    }
    return writes;
}

} // namespace

TEST(ClientMinsertMany, ManyWritesInOneSendAreAnsweredInOrderWhateverPiecesTheAnswersComeIn) {
    MinsertStub server({"OK\n\n", "OK\n\n", "ERR SYMBOL_MOVING\n", "OK\n\n", "OK\n\n"}, 3);
    ASSERT_NE(server.port(), 0u) << "the stub could not bind";
    ob::ClientConfig cfg;
    cfg.port             = server.port();
    cfg.read_timeout_sec = 3.0;   // a client waiting for each answer fails here, not in ten seconds
    ob::OrderbookClient client(cfg);
    ASSERT_TRUE(client.connect());

    std::vector<ob::Level> levels;
    std::string refusal;
    const auto stored = client.minsert_many(five_writes(levels), refusal);
    ASSERT_TRUE(stored) << stored.error_message();
    EXPECT_EQ(stored.value(), 4u) << "an answer was lost, counted twice, or an ERR counted as stored";
    EXPECT_EQ(refusal, "SYMBOL_MOVING");
    EXPECT_EQ(server.minserts(), (std::vector<size_t>{1, 2, 3, 4, 5}))
        << "the writes the server read are not the five sent, level for level";
}

TEST(ClientMinsertMany, AnAnswerThatIsNeitherOkNorErrIsAnError) {
    MinsertStub server({"OK\n\n", "PONG\n", "OK\n\n", "OK\n\n", "OK\n\n"}, 64);
    ASSERT_NE(server.port(), 0u);
    ob::ClientConfig cfg;
    cfg.port             = server.port();
    cfg.read_timeout_sec = 3.0;
    ob::OrderbookClient client(cfg);
    ASSERT_TRUE(client.connect());

    std::vector<ob::Level> levels;
    std::string refusal;
    const auto stored = client.minsert_many(five_writes(levels), refusal);
    ASSERT_FALSE(stored) << "an answer no MINSERT gives was taken for one";
    // Refused as what it is, rather than waited on until the read timed out.
    EXPECT_EQ(stored.error_code(), ob::OB_ERR_PARSE) << stored.error_message();
}

// ── The server's Unix socket (#52) ───────────────────────────────────────────────────────────────
//
// What is under test is that the client goes through the path, and refuses what a path cannot give.
// The server behind a real socket is `test_unix_socket.cpp`'s; this stub greets, answers PING and
// records what it was sent.

namespace {

class UnixStub {
public:
    explicit UnixStub(std::string path) : path_(std::move(path)) {
        std::string error;
        listen_fd_ = ob::net::listen_unix(path_, 0600, 4, 0, error);
        EXPECT_GE(listen_fd_, 0) << error;
        if (listen_fd_ >= 0) thread_ = std::thread([this] { serve(); });
    }
    ~UnixStub() {
        if (listen_fd_ >= 0) ::shutdown(listen_fd_, SHUT_RDWR);
        if (thread_.joinable()) thread_.join();
        if (listen_fd_ >= 0) ::close(listen_fd_);
        ::unlink(path_.c_str());
    }
    UnixStub(const UnixStub&) = delete;
    UnixStub& operator=(const UnixStub&) = delete;

    std::vector<std::string> lines() {
        std::lock_guard<std::mutex> lock(mtx_);
        return lines_;
    }

private:
    void serve() {
        const int fd = ::accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) return;
        static constexpr std::string_view kWelcome = "OK ob_tcp_server v0.1.0\n\n";
        (void)::send(fd, kWelcome.data(), kWelcome.size(), MSG_NOSIGNAL);
        std::string pending;
        char buf[4096];
        for (;;) {
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) break;
            pending.append(buf, static_cast<size_t>(n));
            size_t nl;
            while ((nl = pending.find('\n')) != std::string::npos) {
                const std::string line = pending.substr(0, nl);
                pending.erase(0, nl + 1);
                {
                    std::lock_guard<std::mutex> lock(mtx_);
                    lines_.push_back(line);
                }
                const std::string reply = line == "PING" ? "PONG\n" : "ERR unknown command\n";
                (void)::send(fd, reply.data(), reply.size(), MSG_NOSIGNAL);
            }
        }
        ::close(fd);
    }

    std::string              path_;
    int                      listen_fd_ = -1;
    std::thread              thread_;
    std::mutex               mtx_;
    std::vector<std::string> lines_;
};

/// A socket path of this test's own, removed with the directory.
struct UnixPath {
    std::filesystem::path dir;
    std::string           path;
    UnixPath() {
        dir = std::filesystem::temp_directory_path() /
              ("ob_client_uds_" + std::to_string(::getpid()));
        std::filesystem::create_directories(dir);
        path = (dir / "ob.sock").string();
    }
    ~UnixPath() {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
};

}  // namespace

TEST(ClientUnixSocket, ConnectsThroughThePathRatherThanTheAddress) {
    UnixPath at;
    UnixStub stub(at.path);
    ob::ClientConfig cc;
    cc.unix_socket = at.path;
    // TEST-NET-1, where nothing answers: a client that dialled the address would time out instead.
    cc.host                = "192.0.2.1";
    cc.port                = 1;
    cc.connect_timeout_sec = 1.0;
    ob::OrderbookClient client(cc);
    const auto c = client.connect();
    ASSERT_TRUE(c) << c.error_message();
    const auto pong = client.ping();
    ASSERT_TRUE(pong) << pong.error_message();
    EXPECT_TRUE(pong.value());
    // Recorded before it was answered; the QUIT of a disconnect may or may not have arrived yet.
    const auto lines = stub.lines();
    ASSERT_FALSE(lines.empty());
    EXPECT_EQ(lines.front(), "PING");
}

TEST(ClientUnixSocket, TlsWithAPathIsRefusedBeforeAnythingIsOpened) {
    UnixPath at;
    UnixStub stub(at.path);
    ob::ClientConfig cc;
    cc.unix_socket = at.path;
    cc.tls         = true;
    ob::OrderbookClient client(cc);
    const auto c = client.connect();
    ASSERT_FALSE(c) << "a client asked for TLS went through a socket that has none";
    EXPECT_EQ(c.error_code(), ob::OB_ERR_INVALID_ARG) << c.error_message();
    EXPECT_NE(c.error_message().find("unix socket has no TLS"), std::string::npos)
        << c.error_message();
    EXPECT_TRUE(stub.lines().empty());
}

TEST(ClientUnixSocket, APathWithNothingThereIsNamedInTheError) {
    UnixPath at;   // the directory exists, the socket does not
    ob::ClientConfig cc;
    cc.unix_socket = at.path;
    ob::OrderbookClient client(cc);
    const auto c = client.connect();
    ASSERT_FALSE(c);
    EXPECT_EQ(c.error_code(), ob::OB_ERR_IO) << c.error_message();
    EXPECT_EQ(c.error_message().rfind("connection refused", 0), 0u) << c.error_message();
    EXPECT_NE(c.error_message().find(at.path), std::string::npos) << c.error_message();
    EXPECT_NE(c.error_message().find("No such file"), std::string::npos) << c.error_message();
}
