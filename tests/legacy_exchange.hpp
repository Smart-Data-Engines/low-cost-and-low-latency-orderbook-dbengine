#pragma once

// Ordinary storage writers can produce the files a node from before #169 left behind.
// Keep the two original names here. A version vector alone only has "A.B.EX".
#include "orderbook/columnar_store.hpp"
#include "orderbook/wal.hpp"

#include <gtest/gtest.h>

#include <cstring>
#include <filesystem>
#include <string>

namespace ob::test {

inline void legacy_exchange_segment(const std::string& dir) {
    ColumnarStore store(dir);
    store.set_symbol_exchange("A", "B.EX");
    SnapshotRow row{};
    row.timestamp_ns = 1000;
    row.sequence_number = 1;
    row.price = 200;
    row.quantity = 1;
    row.order_count = 1;
    store.append(row);
    ASSERT_TRUE(store.flush_segment().has_value());
}

inline void legacy_exchange_tail(const std::string& dir) {
    WALWriter writer(dir);
    DeltaUpdate update{};
    std::memcpy(update.symbol, "A.B", sizeof("A.B"));
    std::memcpy(update.exchange, "EX", sizeof("EX"));
    update.timestamp_ns = 1000;
    update.sequence_number = 1;
    update.n_levels = 1;
    Level level{};
    level.price = 100;
    level.qty = 1;
    level.cnt = 1;
    writer.append(update, &level);
    std::memcpy(update.symbol, "A", sizeof("A"));
    std::memcpy(update.exchange, "B.EX", sizeof("B.EX"));
    update.timestamp_ns = 2000;
    update.sequence_number = 2;
    level.price = 200;
    writer.append(update, &level);
    ASSERT_TRUE(writer.flush());
}

inline void expect_unclaimed_tail(const std::string& dir) {
    // Refusing the open must not checkpoint a prefix or publish it on destruction.
    size_t records = 0;
    WALReplayer replay(dir);
    replay.replay_v2([&](const WALReplayContext& ctx) {
        ++records;
        EXPECT_EQ(ctx.header.record_type, WAL_RECORD_DELTA);
    });
    EXPECT_EQ(records, 2u);
    for (const auto& entry : std::filesystem::recursive_directory_iterator(dir)) {
        EXPECT_NE(entry.path().filename(), "meta.json") << entry.path();
    }
}

} // namespace ob
