// #165 part 2b, the store's half: what a merge reads, writes and publishes.
//
// A merge reads a run of a symbol's segments whole, writes their rows as one segment into a working
// directory no reader takes for a segment, and publishes it by swapping it for its inputs under the
// index's lock. What these hold is what makes that safe to do under a query: the swap is one step,
// it refuses inputs another segment lies between and an output that would sort elsewhere - either
// would change the order a scan delivers rows in, which a SNAPSHOT tie and a LIMIT depend on - a
// scan that copied an input keeps it readable until it ends, and a rebuild after a crash keeps each
// row once: it removes a merge nothing published, and the inputs found beside the merged segment
// that replaced them, told from a later segment that took an input's name by what each recorded.

#include <gtest/gtest.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "orderbook/columnar_store.hpp"
#include "orderbook/data_model.hpp"
#include "orderbook/logger.hpp"
#include "orderbook/query_columns.hpp"
#include "orderbook/scan_pool.hpp"
#include "segment_blocks.hpp"

namespace fs = std::filesystem;

namespace {

constexpr uint64_t kSec  = 1'000'000'000ULL;
constexpr uint64_t kBase = 1'790'000'000ULL * kSec;

std::atomic<uint64_t> g_counter{0};

struct TempDir {
    fs::path path;
    TempDir()
        : path(fs::temp_directory_path() /
               ("ob_compaction_store_" + std::to_string(::getpid()) + "_" +
                std::to_string(g_counter.fetch_add(1)))) {
        fs::create_directories(path);
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
    std::string str() const { return path.string(); }
};

ob::SnapshotRow row_at(uint64_t ts, int64_t price, uint16_t level = 1) {
    ob::SnapshotRow row{};
    row.timestamp_ns    = ts;
    row.sequence_number = static_cast<uint64_t>(price);
    row.side            = ob::SIDE_ASK;
    row.level_index     = level;
    row.price           = price;
    row.quantity        = static_cast<uint64_t>(price) * 3;
    row.order_count     = static_cast<uint32_t>(price % 7);
    return row;
}

/// The format the helpers below write segments in (segment formats v3 and v4): the tests of a short
/// segment run in every format, since each says how many rows it holds its own way - 3 and 4 alike,
/// which a start that took a merged segment of 4 for one of 2 would not.
uint32_t g_format = ob::kColumnarFormatVersion;

void use_format(ob::ColumnarStore& store) {
    auto format = store.segment_format();
    format.version = g_format;
    store.set_segment_format(format);
}

/// What a storage that did not keep what it acknowledged leaves: a segment's timestamps short of
/// its rows - in format 2 its `ts.col` holding one, in format 3 its one file a byte short of what
/// its directory says.
void shorten_timestamps(const std::string& segment_dir) {
    const std::string v3 = segment_dir + "/" + ob::kColumnsV3File;
    if (fs::exists(v3)) {
        fs::resize_file(v3, fs::file_size(v3) - 1);
    } else {
        fs::resize_file(segment_dir + "/ts.col", sizeof(uint64_t));
    }
}

struct Stamp {
    uint64_t identity{77};
    uint32_t file{1};
    uint64_t offset{0};
    uint64_t epoch{0};
};

/// A segment as a seal writes it, by a store whose segments go elsewhere.
ob::SegmentMeta written(const std::string& base, const std::string& symbol,
                        const std::vector<std::pair<uint64_t, int64_t>>& rows, Stamp stamp = {}) {
    ob::ColumnarStore writer(base, ob::ColumnarStore::kDefaultSegmentDurationNs,
                             ob::ColumnarStore::OwnIndex::kNo);
    use_format(writer);
    writer.set_symbol_exchange(symbol, "EX");
    writer.set_wal_position(stamp.identity, stamp.file, stamp.offset);
    writer.set_seal_epoch(stamp.epoch);
    for (const auto& [ts, price] : rows) writer.append(row_at(ts, price));
    auto meta = writer.flush_segment();
    EXPECT_TRUE(meta.has_value());
    return meta.value_or(ob::SegmentMeta{});
}

/// The merge of `inputs`, read from `store` and written into its working directory beside them.
ob::SegmentMeta merged(const ob::ColumnarStore& store, const std::string& base,
                       const std::vector<ob::SegmentMeta>& inputs) {
    ob::ColumnarStore writer(base, UINT64_MAX, ob::ColumnarStore::OwnIndex::kNo);
    use_format(writer);
    writer.set_symbol_exchange(inputs.front().symbol, inputs.front().exchange);
    uint64_t last_row = 0, epoch = 0;
    uint32_t level = 0, file = 0;
    uint64_t offset = 0;
    std::vector<ob::SegmentInput> named;
    for (const auto& in : inputs) {
        EXPECT_TRUE(store.read_segment(in, [&](const ob::SnapshotRow& r) { writer.append(r); }));
        last_row = std::max(last_row, in.last_row_ts_ns);
        epoch = std::max(epoch, in.seal_epoch);
        level = std::max(level, in.merge_level);
        if (in.wal_file_index > file || (in.wal_file_index == file && in.wal_byte_offset > offset)) {
            file = in.wal_file_index;
            offset = in.wal_byte_offset;
        }
        named.push_back(ob::SegmentInput::of(in));
    }
    writer.set_wal_position(inputs.front().wal_identity, file, offset);
    writer.set_seal_epoch(epoch);
    writer.set_lineage(level + 1, std::move(named), last_row);
    const fs::path parent = fs::path(inputs.front().dir_path).parent_path();
    static int seq = 0;
    const std::string dir =
        (parent / ("1_1_" + std::to_string(++seq) + std::string(ob::ColumnarStore::kCompactingSuffix)))
            .string();
    auto meta = writer.flush_segment_into(dir);
    EXPECT_TRUE(meta.has_value());
    return meta.value_or(ob::SegmentMeta{});
}

/// Publish a working directory by renaming it to a segment's name, as the engine does.
bool rename_to_segment(ob::SegmentMeta& meta) {
    const fs::path from(meta.dir_path);
    const fs::path to = from.parent_path() / (std::to_string(meta.start_ts_ns) + "_" +
                                              std::to_string(meta.end_ts_ns) + "_merged");
    std::error_code ec;
    fs::rename(from, to, ec);
    if (ec) return false;
    meta.dir_path = to.string();
    return true;
}

std::vector<ob::SnapshotRow> delivered(const ob::ColumnarStore& store, const std::string& symbol) {
    std::vector<ob::SnapshotRow> out;
    store.scan(0, UINT64_MAX, symbol, "EX", ob::ColumnSet::all(),
               [&](const ob::SnapshotRow& r) { out.push_back(r); });
    return out;
}

bool same_rows(const std::vector<ob::SnapshotRow>& a, const std::vector<ob::SnapshotRow>& b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (a[i].timestamp_ns != b[i].timestamp_ns || a[i].price != b[i].price ||
            a[i].quantity != b[i].quantity || a[i].order_count != b[i].order_count ||
            a[i].side != b[i].side || a[i].level_index != b[i].level_index ||
            a[i].sequence_number != b[i].sequence_number) {
            return false;
        }
    }
    return true;
}

}  // namespace

TEST(CompactionStore, ConsecutiveWritesCountLiveRanksAcrossTimeTiersAndRemovals) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    std::vector<ob::SegmentMeta> live;
    auto add = [&](uint64_t start, uint64_t width) {
        const auto m = written(dir.str(), "A", {{kBase + start, 10}, {kBase + start + width, 20}});
        ASSERT_EQ(store.merge_segments({m}), 0u);
        live.push_back(m);
    };
    // The oracle is the write history with the removed entries left out. A range in
    // this list is consecutive, dropping any interior entry breaks that property.
    const auto check = [&]() {
        ASSERT_EQ(store.segment_count(), live.size());
        for (size_t i = 0; i < live.size(); ++i) {
            for (size_t j = i; j < live.size(); ++j) {
                SCOPED_TRACE(i);
                SCOPED_TRACE(j);
                EXPECT_TRUE(store.consecutive_writes(
                    std::span<const ob::SegmentMeta>(live).subspan(i, j - i + 1)));
                if (j > i + 1) {
                    const std::vector<ob::SegmentMeta> gap{live[j], live[i]};
                    EXPECT_FALSE(store.consecutive_writes(gap));
                }
            }
        }
    };
    add(10, 4);
    add(30, 4);
    add(40, 16);
    add(50, 4);
    check();
    add(20, 4);   // a late write between earlier segments
    add(60, 4);
    add(15, 4);   // another even earlier insertion
    add(70, 16);
    check();
    // Remove a segment at the front and one in the middle.
    ASSERT_EQ(store.remove_segments({live[0].dir_path, live[3].dir_path}), 2u);
    live.erase(live.begin() + 3);
    live.erase(live.begin());
    check();
    ASSERT_EQ(store.delete_expired_segments(kBase + 26).first, 2u);
    std::erase_if(live, [](const auto& m) { return m.end_ts_ns < kBase + 26; });
    check();
    add(35, 4);
    check();
}

TEST(CompactionStore, AMergeUpdatesRanksInBothOrdersAndKeepsTheOtherEntries) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1, 10}});
    const auto b = written(dir.str(), "A", {{kBase + 3, 20}});
    const auto c = written(dir.str(), "A", {{kBase + 5, 30}});
    ASSERT_EQ(store.merge_segments({a, b, c}), 0u);
    const auto observe = [&](const std::vector<ob::SegmentMeta>& inputs) {
        auto& logger = ob::StructuredLogger::instance();
        const auto previous = logger.level();
        logger.set_level(ob::LogLevel::DEBUG);
        testing::internal::CaptureStderr();
        const bool ok = store.consecutive_writes(inputs);
        const auto log = testing::internal::GetCapturedStderr();
        logger.set_level(previous);
        EXPECT_TRUE(ok);
        return log;
    };
    EXPECT_NE(observe({a, b, c}).find("write rank groups=1"), std::string::npos);
    const auto late = written(dir.str(), "A", {{kBase + 4, 40}});
    ASSERT_EQ(store.merge_segments({late}), 0u);
    EXPECT_NE(observe({a, b, c, late}).find("write rank groups=1"), std::string::npos);
    // Keep entries on both sides when replacing the middle pair. The merge
    // writes C then the late entry. Publication names the inputs by start.
    const auto d = written(dir.str(), "A", {{kBase + 6, 50}});
    const auto e = written(dir.str(), "A", {{kBase + 7, 60}});
    ASSERT_EQ(store.merge_segments({d, e}), 0u);
    const auto before = delivered(store, "A");
    const auto tail = merged(store, dir.str(), {c, late});
    ASSERT_EQ(store.replace_segments({late, c}, tail, rename_to_segment).outcome,
              ob::ColumnarStore::Replaced::kYes);
    EXPECT_NE(observe(store.index()).find("write rank groups=1"), std::string::npos);
    EXPECT_TRUE(same_rows(delivered(store, "A"), before));
    const auto out = merged(store, dir.str(), {a, b});
    ASSERT_EQ(store.replace_segments({a, b}, out, rename_to_segment).outcome,
              ob::ColumnarStore::Replaced::kYes);
    EXPECT_TRUE(store.consecutive_writes(store.index()));
}

TEST(CompactionStore, RankGapsSurviveSplitsReverseInsertionAndRemovingABoundary) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    std::vector<ob::SegmentMeta> live;
    for (size_t i = 0; i < 193; ++i) {
        live.push_back(written(dir.str(), "A", {{kBase + i, 1}}));
    }
    // Restore in descending rank order. Insert into the first group repeatedly.
    ASSERT_EQ(store.merge_segments({live.rbegin(), live.rend()}), 0u);
    const auto verify = [&]() {
        ASSERT_TRUE(store.consecutive_writes(live));
        for (size_t i = 1; i < live.size(); ++i) {
            EXPECT_TRUE(store.consecutive_writes(std::span<const ob::SegmentMeta>(live).subspan(i - 1, 2)));
            if (i > 1) {
                EXPECT_FALSE(store.consecutive_writes(std::vector<ob::SegmentMeta>{live[i - 2], live[i]}));
            }
        }
    };
    verify();
    std::vector<std::string> paths;
    for (size_t i = 32; i < 129; ++i) paths.push_back(live[i].dir_path);
    ASSERT_EQ(store.remove_segments(paths), paths.size());
    live.erase(live.begin() + 32, live.begin() + 129);
    verify();
    // Inserting after a gap must find the right group even when an upper bound is gone.
    live.push_back(written(dir.str(), "A", {{kBase + 17, 7}}));
    ASSERT_EQ(store.merge_segments({live.back()}), 0u);
    verify();
}

TEST(CompactionStore, RepeatedRanksAtASplitCountEveryFileOnce) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    std::vector<ob::SegmentMeta> same;
    for (size_t i = 0; i < 130; ++i) {
        auto m = written(dir.str(), "A", {{kBase + i, 1}});
        m.write_order = 17;
        same.push_back(std::move(m));
    }
    ASSERT_EQ(store.merge_segments(same), 0u);
    EXPECT_TRUE(store.consecutive_writes(same));
    EXPECT_FALSE(store.consecutive_writes(std::span<const ob::SegmentMeta>(same).first(129)));
    ASSERT_EQ(store.delete_expired_segments(kBase + 129).first, 129u);
    EXPECT_TRUE(store.consecutive_writes(std::span<const ob::SegmentMeta>(same).last(1)));
}

TEST(CompactionStore, ARangeNeighbourCannotMoveAnInterveningWriteAtTheSameTime) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const uint64_t t = kBase + 4 * kSec;
    const auto a = written(dir.str(), "A", {{kBase, 10}, {t, 11}});
    const auto between = written(dir.str(), "A", {{kBase + 2 * kSec, 20}, {t, 21}});
    const auto b = written(dir.str(), "A", {{kBase + kSec, 30}, {t, 31}});
    ASSERT_EQ(store.merge_segments({a, between, b}), 0u);
    // By start a, b and then between. By write a, between and then b.
    const std::vector<ob::SegmentMeta> inputs{a, b};
    ASSERT_TRUE(store.consecutive_writes(std::vector<ob::SegmentMeta>{a, between, b}));
    EXPECT_FALSE(store.consecutive_writes(inputs));
    auto out = merged(store, dir.str(), inputs);
    bool published = false;
    const auto result = store.replace_segments(inputs, out, [&](ob::SegmentMeta&) {
        published = true;
        return true;
    });
    EXPECT_FALSE(published);
    EXPECT_EQ(result.outcome, ob::ColumnarStore::Replaced::kNotConsecutive);
    EXPECT_TRUE(same_rows(delivered(store, "A"), {row_at(kBase, 10), row_at(t, 11),
                                                 row_at(kBase + 2 * kSec, 20), row_at(t, 21),
                                                 row_at(kBase + kSec, 30), row_at(t, 31)}));
}

TEST(CompactionStore, UnrankedSegmentsKeepTheirOldOrderBeforeAnyNewWrite) {
    TempDir dir;
    const auto t = kBase + 12;
    {
        ob::ColumnarStore store(dir.str());
        const auto first = written(dir.str(), "A", {{t, 7}});
        const auto second = written(dir.str(), "A", {{t - 1, 4}, {t, 5}});
        for (const auto& m : {first, second}) {
            const auto path = m.dir_path + "/meta.json";
            std::ifstream in(path);
            std::string json(std::istreambuf_iterator<char>(in), {});
            const auto pos = json.find(",\"write_order\":");
            ASSERT_NE(pos, std::string::npos);
            const auto end = json.find(',', pos + 1);
            ASSERT_NE(end, std::string::npos);
            json.erase(pos, end - pos);
            std::ofstream(path, std::ios::trunc) << json;
        }
    }
    ob::ColumnarStore store(dir.str());
    store.open_existing();
    const auto old = store.index();
    ASSERT_EQ(old.size(), 2u);
    EXPECT_EQ(old[0].write_order, 0u);
    EXPECT_EQ(old[1].write_order, 0u);
    EXPECT_TRUE(store.consecutive_writes(old));
    const auto later = written(dir.str(), "A", {{kBase, 3}, {t, 9}});
    ASSERT_GT(later.write_order, 0u);
    ASSERT_EQ(store.merge_segments({later}), 0u);
    EXPECT_FALSE(store.consecutive_writes(store.index()));
    EXPECT_TRUE(same_rows(delivered(store, "A"), {row_at(t - 1, 4), row_at(t, 5), row_at(t, 7),
                                                 row_at(kBase, 3), row_at(t, 9)}));
}

TEST(CompactionStore, RollingOverWithinASealGivesEachSegmentItsOwnRank) {
    TempDir dir;
    const auto t = kBase + 3;
    {
        ob::ColumnarStore writer(dir.str(), kSec);
        writer.set_symbol_exchange("A", "EX");
        writer.set_seal_epoch(4);
        writer.append(row_at(t, 7));
        writer.append(row_at(t + kSec, 1));
        writer.append(row_at(t - 1, 2));
        writer.append(row_at(t, 3));
        ASSERT_TRUE(writer.flush_segment());
    }
    ob::ColumnarStore store(dir.str());
    store.open_existing();
    const auto segments = store.index();
    ASSERT_EQ(segments.size(), 2u);
    EXPECT_EQ(segments[0].seal_epoch, segments[1].seal_epoch);
    EXPECT_GT(segments[0].write_order, segments[1].write_order);
    std::vector<int64_t> tied;
    store.scan_by_time(t, t, "A", "EX", ob::ColumnSet::all(), {}, [&](const ob::SnapshotRow& r) {
        tied.push_back(r.price);
        return true;
    });
    EXPECT_EQ(tied, (std::vector<int64_t>{7, 3}));
    // A new writer attached to this directory must continue past the restored high water mark.
    const auto next = written(dir.str() + "/.", "A", {{t, 9}});
    EXPECT_GT(next.write_order, segments[0].write_order);
}

TEST(CompactionStore, AWriteRankCannotWrapIntoTheLegacyRange) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    store.set_symbol_exchange("A", "EX");
    auto imported = written(dir.str(), "A", {{kBase, 7}});
    imported.write_order = UINT64_MAX;
    ASSERT_EQ(store.merge_segments({imported}), 0u);
    store.append(row_at(kBase, 3));
    EXPECT_THROW(store.flush_segment(), std::overflow_error);
    store.abandon_active();
    EXPECT_EQ(store.segment_count(), 1u);
}

TEST(CompactionStore, AMergeReadsASegmentWholeInTheOrderItHoldsItsRows) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    // Out of time order on purpose: a merge keeps the order rows were written in, not their times.
    const auto seg = written(dir.str(), "A", {{kBase + 3 * kSec, 30}, {kBase + 1 * kSec, 10},
                                              {kBase + 2 * kSec, 20}});
    store.merge_segments({seg});
    std::vector<ob::SnapshotRow> rows;
    ASSERT_TRUE(store.read_segment(seg, [&](const ob::SnapshotRow& r) { rows.push_back(r); }));
    EXPECT_TRUE(same_rows(rows, {row_at(kBase + 3 * kSec, 30), row_at(kBase + 1 * kSec, 10),
                                 row_at(kBase + 2 * kSec, 20)}));
}

TEST(CompactionStore, AMergeDoesNotTakeASegmentWithAShortColumn) {
    for (const uint32_t format : {ob::kColumnarFormatV2, ob::kColumnarFormatV3, ob::kColumnarFormatV4}) {
        SCOPED_TRACE(format);
        g_format = format;
        TempDir dir;
        ob::ColumnarStore store(dir.str());
        const auto seg = written(dir.str(), "A", {{kBase + 1 * kSec, 10}, {kBase + 2 * kSec, 20}});
        ASSERT_EQ(seg.format_version, format);
        store.merge_segments({seg});
        // One timestamp of two: a query pads the second row's with zero, and a merge must not write it.
        shorten_timestamps(seg.dir_path);
        size_t rows = 0;
        EXPECT_FALSE(store.read_segment(seg, [&](const ob::SnapshotRow&) { ++rows; }));
        EXPECT_EQ(rows, 0u) << "a segment that cannot be merged whole handed over rows";
    }
    g_format = ob::kColumnarFormatVersion;
}

TEST(CompactionStore, AMergedSegmentIsWrittenWhereItIsToldAndSaysWhatItReplaced) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 10}, {kBase + 5 * kSec, 50}},
                           {77, 1, 100, 4});
    const auto b = written(dir.str(), "A", {{kBase + 6 * kSec, 60}, {kBase + 2 * kSec, 20}},
                           {77, 1, 200, 5});
    store.merge_segments({a, b});
    const auto out = merged(store, dir.str(), {a, b});
    EXPECT_TRUE(ob::ColumnarStore::is_compacting_dir(fs::path(out.dir_path).filename().string()));
    EXPECT_EQ(out.row_count, 4u);
    EXPECT_EQ(out.start_ts_ns, kBase + 1 * kSec);
    EXPECT_EQ(out.end_ts_ns, kBase + 6 * kSec);
    EXPECT_EQ(out.merge_level, 1u);
    EXPECT_EQ(out.seal_epoch, 5u);
    EXPECT_EQ(out.wal_byte_offset, 200u);
    // The later of the inputs' last rows, not the last row appended, which is b's second.
    EXPECT_EQ(out.last_row_ts_ns, kBase + 5 * kSec);
    EXPECT_EQ(b.last_row_ts_ns, kBase + 2 * kSec);
    EXPECT_EQ(a.last_row_ts_ns, kBase + 5 * kSec);
    EXPECT_EQ(out.last_row_ts_ns, std::max(a.last_row_ts_ns, b.last_row_ts_ns));

    std::ifstream f(out.dir_path + "/meta.json");
    const std::string json((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    // The merge's keys come after every key an older build reads, which finds a key by its first
    // occurrence: an input's row count must not be what it reads as the segment's.
    const auto list = json.find("\"compacted_from\":[");
    ASSERT_NE(list, std::string::npos) << json;
    EXPECT_LT(json.find("\"row_count\":4"), list) << json;
    EXPECT_EQ(json.find("\"row_count\":", list), std::string::npos) << json;
    EXPECT_NE(json.find("\"dir\":\"" + fs::path(a.dir_path).filename().string() + "\"", list),
              std::string::npos) << json;

    // And a working directory is written once: a second merge into it is refused, and leaves it.
    ob::ColumnarStore again(dir.str(), UINT64_MAX, ob::ColumnarStore::OwnIndex::kNo);
    again.set_symbol_exchange("A", "EX");
    again.append(row_at(kBase + 9 * kSec, 90));
    EXPECT_THROW(again.flush_segment_into(out.dir_path), std::runtime_error);
    EXPECT_TRUE(fs::exists(out.dir_path + "/meta.json"));
    // Its rows are still active, and a store destroyed with active rows writes them as a segment
    // of its own: whoever merges has to abandon them.
    again.abandon_active();
}

TEST(CompactionStore, APartitionViewHoldsWhatLiesBetweenItsMembers) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    constexpr uint64_t kHour = 3600 * kSec;
    const uint64_t p = (kBase / kHour) * kHour;
    const auto a = written(dir.str(), "A", {{p + 10 * kSec, 1}, {p + 20 * kSec, 2}});
    // Starts between a and c and ends in the next hour: in the order a scan delivers, and not the
    // partition's.
    const auto wide = written(dir.str(), "A", {{p + kHour + 5 * kSec, 3}, {p + 30 * kSec, 4}});
    const auto c = written(dir.str(), "A", {{p + 40 * kSec, 5}});
    const auto other = written(dir.str(), "B", {{p + 25 * kSec, 6}});
    store.merge_segments({a, wide, c, other});
    const auto view = store.partition_view("A", "EX", p, p + kHour);
    ASSERT_EQ(view.segments.size(), 3u);
    EXPECT_EQ(view.segments[0].dir_path, a.dir_path);
    EXPECT_EQ(view.segments[1].dir_path, wide.dir_path);
    EXPECT_EQ(view.segments[2].dir_path, c.dir_path);
    EXPECT_EQ(view.member, (std::vector<bool>{true, false, true}));
    EXPECT_TRUE(store.partition_view("A", "EX", p + 2 * kHour, p + 3 * kHour).segments.empty());
}

TEST(CompactionStore, AReplacementSwapsInOneStepAndDeliversTheSameRowsInTheSameOrder) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto before_seg = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
    const auto a = written(dir.str(), "A", {{kBase + 2 * kSec, 2}, {kBase + 3 * kSec, 3}});
    // A tie with a's second row - same time, same level: which a SNAPSHOT keeps is which comes last.
    const auto b = written(dir.str(), "A", {{kBase + 3 * kSec, 33}, {kBase + 4 * kSec, 4}});
    const auto c = written(dir.str(), "A", {{kBase + 5 * kSec, 5}});
    const auto after_seg = written(dir.str(), "A", {{kBase + 9 * kSec, 9}});
    store.merge_segments({before_seg, a, b, c, after_seg});
    const auto rows_before = delivered(store, "A");

    auto out = merged(store, dir.str(), {a, b, c});
    EXPECT_EQ(out.write_order, c.write_order);
    int published = 0;
    const auto result = store.replace_segments({a, b, c}, out, [&](ob::SegmentMeta& m) {
        ++published;
        return rename_to_segment(m);
    });
    ASSERT_EQ(result.outcome, ob::ColumnarStore::Replaced::kYes);
    EXPECT_EQ(published, 1);
    EXPECT_EQ(store.segment_count(), 3u);
    EXPECT_TRUE(same_rows(delivered(store, "A"), rows_before))
        << "the merge changed what a scan delivers, or the order it delivers it in";
    // Nothing reads the inputs any more, and nothing held the generation they were copied under.
    EXPECT_TRUE(result.readers_before.expired());
}

TEST(CompactionStore, InputsOfFormats3And4MergeIntoEitherWithTheirRowsAsTheyWere) {
    // #250: a node set from format 4 back to 3 merges segments it wrote in both. The merge is in the
    // format the node writes and holds every input's rows in their order - in 3 with no block in
    // steps, though its format-4 input had them, since a merge encodes its rows anew and the build
    // before reads what it wrote. A merge of 4 writes them again.
    using ob::segment_blocks::block_encodings;
    using ob::segment_blocks::kSteps;
    using ob::segment_blocks::kTransformMask;
    constexpr size_t kTimeColumn = 0;
    // An update's levels at one time, the updates a step apart and of no short period: timestamps a
    // seal of 4 writes as steps, as in Format4WritesABooksTimesAndNumbersAsStepsAndFormat3Never.
    const auto updates = [](uint64_t from, int64_t first_price) {
        std::vector<std::pair<uint64_t, int64_t>> rows;
        uint64_t x = from;
        const auto next = [&x] {
            x = x * 6364136223846793005ULL + 1442695040888963407ULL;
            return x >> 33;
        };
        uint64_t at = from;
        int64_t price = first_price;
        for (int u = 0; u < 300; ++u) {
            at += 100'000 + next() % 5'000;
            const uint64_t levels = 1 + next() % 19;
            for (uint64_t l = 0; l < levels; ++l) rows.emplace_back(at, price++);
        }
        return rows;
    };
    for (const uint32_t format : {ob::kColumnarFormatV3, ob::kColumnarFormatV4}) {
        SCOPED_TRACE(format);
        TempDir dir;
        std::vector<ob::SnapshotRow> rows_before;
        {
            ob::ColumnarStore store(dir.str());
            g_format = ob::kColumnarFormatV3;
            const auto three = written(dir.str(), "A", updates(kBase + 1 * kSec, 1'000), {77, 1, 10, 1});
            g_format = ob::kColumnarFormatV4;
            const auto four = written(dir.str(), "A", updates(kBase + 2 * kSec, 100'000), {77, 1, 20, 2});
            ASSERT_EQ(three.format_version, ob::kColumnarFormatV3);
            ASSERT_EQ(four.format_version, ob::kColumnarFormatV4);
            ASSERT_EQ(block_encodings(four.dir_path).at(kTimeColumn) & kTransformMask, kSteps)
                << "the format-4 input holds no steps for the merge to write anew";
            store.merge_segments({three, four});
            rows_before = delivered(store, "A");

            g_format = format;
            const auto out = merged(store, dir.str(), {three, four});
            EXPECT_EQ(out.format_version, format);
            const auto blocks = block_encodings(out.dir_path);
            ASSERT_EQ(blocks.size(), 7u);
            if (format == ob::kColumnarFormatV3) {
                for (size_t c = 0; c < blocks.size(); ++c) {
                    EXPECT_NE(blocks[c] & kTransformMask, kSteps) << "column " << c << " in steps in format 3";
                }
            } else {
                EXPECT_EQ(blocks[kTimeColumn] & kTransformMask, kSteps) << "a merge of 4 wrote no steps";
            }
            const auto result = store.replace_segments({three, four}, out, [](ob::SegmentMeta& m) {
                return rename_to_segment(m);
            });
            ASSERT_EQ(result.outcome, ob::ColumnarStore::Replaced::kYes);
            EXPECT_TRUE(same_rows(delivered(store, "A"), rows_before))
                << "the merge changed what a scan delivers, or the order it delivers it in";
        }
        // And a start reads the merged segment as it was written.
        ob::ColumnarStore reopened(dir.str());
        reopened.open_existing();
        EXPECT_EQ(reopened.segment_count(), 1u);
        EXPECT_TRUE(same_rows(delivered(reopened, "A"), rows_before));
    }
    g_format = ob::kColumnarFormatVersion;
}

TEST(CompactionStore, AReplacementRefusesAnInputThatIsGone) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
    const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}});
    store.merge_segments({a, b});
    const auto out = merged(store, dir.str(), {a, b});
    ASSERT_EQ(store.remove_segments({b.dir_path}), 1u);   // what retention's sweep would do
    bool called = false;
    const auto result = store.replace_segments({a, b}, out, [&](ob::SegmentMeta&) {
        called = true;
        return true;
    });
    EXPECT_EQ(result.outcome, ob::ColumnarStore::Replaced::kInputGone);
    EXPECT_FALSE(called) << "a merge of a segment no longer indexed was published";
    EXPECT_EQ(store.segment_count(), 1u);
}

TEST(CompactionStore, AReplacementRefusesInputsAnotherSegmentLiesBetween) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
    const auto between = written(dir.str(), "A", {{kBase + 2 * kSec, 2}});
    const auto c = written(dir.str(), "A", {{kBase + 3 * kSec, 3}});
    store.merge_segments({a, between, c});
    const auto rows_before = delivered(store, "A");
    const auto out = merged(store, dir.str(), {a, c});
    bool called = false;
    const auto result = store.replace_segments({a, c}, out, [&](ob::SegmentMeta&) {
        called = true;
        return true;
    });
    EXPECT_EQ(result.outcome, ob::ColumnarStore::Replaced::kNotConsecutive);
    EXPECT_FALSE(called);
    EXPECT_TRUE(same_rows(delivered(store, "A"), rows_before));
}

TEST(CompactionStore, AReplacementRefusesAnOutputThatWouldSortElsewhere) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    // Three segments of one range: their order is their directories' names, which a merged
    // segment's is not chosen to keep.
    const std::vector<std::pair<uint64_t, int64_t>> rows = {{kBase + 1 * kSec, 1},
                                                            {kBase + 2 * kSec, 2}};
    const auto a = written(dir.str(), "A", rows);
    const auto b = written(dir.str(), "A", rows);
    const auto next = written(dir.str(), "A", rows);
    store.merge_segments({a, b, next});
    const auto view = store.partition_view("A", "EX", 0, UINT64_MAX);
    ASSERT_EQ(view.segments.size(), 3u);
    const auto out = merged(store, dir.str(), {view.segments[0], view.segments[1]});
    bool called = false;
    const auto result = store.replace_segments({view.segments[0], view.segments[1]}, out,
                                               [&](ob::SegmentMeta&) {
                                                   called = true;
                                                   return true;
                                               });
    EXPECT_EQ(result.outcome, ob::ColumnarStore::Replaced::kWouldMove);
    EXPECT_FALSE(called);
}

TEST(CompactionStore, APublicationThatFailsLeavesTheIndexAsItWas) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
    const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}});
    store.merge_segments({a, b});
    const auto rows_before = delivered(store, "A");
    const auto out = merged(store, dir.str(), {a, b});
    const auto result = store.replace_segments({a, b}, out, [](ob::SegmentMeta&) { return false; });
    EXPECT_EQ(result.outcome, ob::ColumnarStore::Replaced::kPublishFailed);
    EXPECT_EQ(store.segment_count(), 2u);
    EXPECT_TRUE(same_rows(delivered(store, "A"), rows_before));
}

TEST(CompactionStore, AScanThatCopiedAnInputKeepsItReadableUntilItEnds) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}, {kBase + 2 * kSec, 2}});
    const auto b = written(dir.str(), "A", {{kBase + 3 * kSec, 3}});
    store.merge_segments({a, b});
    const auto out = merged(store, dir.str(), {a, b});

    std::mutex m;
    std::condition_variable cv;
    bool in_scan = false, go_on = false;
    std::vector<int64_t> seen;
    std::thread reader([&] {
        store.scan(0, UINT64_MAX, "A", "EX", ob::ColumnSet::all(), [&](const ob::SnapshotRow& r) {
            std::unique_lock<std::mutex> lock(m);
            seen.push_back(r.price);
            if (seen.size() == 1) {
                in_scan = true;
                cv.notify_all();
                cv.wait(lock, [&] { return go_on; });
            }
        });
    });
    {
        std::unique_lock<std::mutex> lock(m);
        cv.wait(lock, [&] { return in_scan; });
    }
    const auto result = store.replace_segments({a, b}, out, rename_to_segment);
    ASSERT_EQ(result.outcome, ob::ColumnarStore::Replaced::kYes);
    // A scan that starts now reads the merged segment and holds a later generation, which is not
    // what keeps the inputs.
    EXPECT_EQ(delivered(store, "A").size(), 3u);
    EXPECT_FALSE(result.readers_before.expired())
        << "the inputs' files could have been removed under a scan that is reading them";
    {
        std::lock_guard<std::mutex> lock(m);
        go_on = true;
    }
    cv.notify_all();
    reader.join();
    EXPECT_EQ(seen, (std::vector<int64_t>{1, 2, 3})) << "the scan that copied the inputs lost rows";
    EXPECT_TRUE(result.readers_before.expired());
}

TEST(CompactionStore, AScanOnThePoolKeepsWhatItCopiedReadableUntilItsLastPartEnds) {
    // #246, requirement 2.6: a scan divided among a pool's threads holds the generation it took
    // until every part has read, so a merge that replaces segments while one part waits on them
    // keeps their files, and the scan delivers every row of them in order.
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}, {kBase + 2 * kSec, 2}});
    const auto b = written(dir.str(), "A", {{kBase + 3 * kSec, 3}});
    const auto c = written(dir.str(), "A", {{kBase + 4 * kSec, 4}});
    store.merge_segments({a, b, c});
    const auto out = merged(store, dir.str(), {a, b});

    std::mutex m;
    std::condition_variable cv;
    bool held = false, go_on = false;

    // A part that keeps its rows' prices, and waits on the batch that holds segment `a`'s first.
    class Part final : public ob::ScanPart {
    public:
        Part(std::mutex& m, std::condition_variable& cv, bool& held, bool& go_on)
            : m_(m), cv_(cv), held_(held), go_on_(go_on) {}
        ob::BatchVerdict take(const ob::RowBatch& batch) override {
            for (const uint32_t r : batch.rows) prices.push_back(batch.price[r]);
            if (prices.front() == 1) {
                std::unique_lock<std::mutex> lock(m_);
                held_ = true;
                cv_.notify_all();
                cv_.wait(lock, [&] { return go_on_; });
            }
            return {};
        }
        uint64_t rows() const override { return prices.size(); }
        std::vector<int64_t> prices;

    private:
        std::mutex& m_;
        std::condition_variable& cv_;
        bool& held_;
        bool& go_on_;
    };

    ob::ScanPool pool(2, nullptr);
    std::atomic<int> parts{0};
    std::vector<int64_t> seen;
    std::thread reader([&] {
        ob::PartsScan how;
        how.pool = &pool;
        how.divide_small = true;
        how.direct = [](const ob::RowBatch&) -> ob::BatchVerdict {
            ADD_FAILURE() << "the scan was not divided";
            return {};
        };
        how.make_part = [&]() -> std::unique_ptr<ob::ScanPart> {
            ++parts;
            return std::make_unique<Part>(m, cv, held, go_on);
        };
        how.fold = [&seen](ob::ScanPart& part) {
            const auto& prices = static_cast<Part&>(part).prices;
            seen.insert(seen.end(), prices.begin(), prices.end());
            return true;
        };
        store.scan_parts(0, UINT64_MAX, "A", "EX", ob::ColumnSet::all(), ob::RowFilter{}, how);
    });
    {
        std::unique_lock<std::mutex> lock(m);
        cv.wait(lock, [&] { return held; });
    }
    const auto result = store.replace_segments({a, b}, out, rename_to_segment);
    ASSERT_EQ(result.outcome, ob::ColumnarStore::Replaced::kYes);
    EXPECT_EQ(delivered(store, "A").size(), 4u);
    EXPECT_FALSE(result.readers_before.expired())
        << "the inputs' files could have been removed under a part that is reading them";
    {
        std::lock_guard<std::mutex> lock(m);
        go_on = true;
    }
    cv.notify_all();
    reader.join();
    EXPECT_EQ(parts.load(), 3) << "a part a segment";
    EXPECT_EQ(seen, (std::vector<int64_t>{1, 2, 3, 4})) << "the divided scan lost or reordered rows";
    EXPECT_TRUE(result.readers_before.expired());
}

TEST(CompactionStore, AGenerationKeepsEveryYoungerOneAlive) {
    TempDir dir;
    ob::ColumnarStore store(dir.str());
    const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
    const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}});
    const auto c = written(dir.str(), "A", {{kBase + 5 * kSec, 5}});
    const auto d = written(dir.str(), "A", {{kBase + 6 * kSec, 6}});
    store.merge_segments({a, b, c, d});

    std::mutex m;
    std::condition_variable cv;
    bool in_scan = false, go_on = false;
    std::thread reader([&] {
        size_t n = 0;
        store.scan(0, UINT64_MAX, "A", "EX", ob::ColumnSet::all(), [&](const ob::SnapshotRow&) {
            if (++n > 1) return;
            std::unique_lock<std::mutex> lock(m);
            in_scan = true;
            cv.notify_all();
            cv.wait(lock, [&] { return go_on; });
        });
    });
    {
        std::unique_lock<std::mutex> lock(m);
        cv.wait(lock, [&] { return in_scan; });
    }
    // The scan copied all four; the second replacement's inputs are among them, though its
    // generation began after the scan did.
    const auto first = store.replace_segments({a, b}, merged(store, dir.str(), {a, b}),
                                              rename_to_segment);
    ASSERT_EQ(first.outcome, ob::ColumnarStore::Replaced::kYes);
    const auto second = store.replace_segments({c, d}, merged(store, dir.str(), {c, d}),
                                               rename_to_segment);
    ASSERT_EQ(second.outcome, ob::ColumnarStore::Replaced::kYes);
    EXPECT_FALSE(first.readers_before.expired());
    EXPECT_FALSE(second.readers_before.expired())
        << "a younger generation expired while a scan from an older one still read its inputs";
    {
        std::lock_guard<std::mutex> lock(m);
        go_on = true;
    }
    cv.notify_all();
    reader.join();
    EXPECT_TRUE(first.readers_before.expired());
    EXPECT_TRUE(second.readers_before.expired());
}

TEST(CompactionStore, ARebuildRemovesAMergeNothingPublished) {
    TempDir dir;
    {
        ob::ColumnarStore store(dir.str());
        const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}});
        const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}});
        store.merge_segments({a, b});
        const auto out = merged(store, dir.str(), {a, b});
        ASSERT_TRUE(fs::exists(out.dir_path + "/meta.json"));
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.segment_count(), 2u) << "a merge nothing published was indexed";
    EXPECT_EQ(reopened.last_rebuild_removed().staging, 1u);
    EXPECT_EQ(reopened.last_rebuild_removed().superseded, 0u);
    for (const auto& e : fs::recursive_directory_iterator(dir.path)) {
        EXPECT_FALSE(ob::ColumnarStore::is_compacting_dir(e.path().filename().string()))
            << e.path();
    }
    EXPECT_EQ(delivered(reopened, "A").size(), 2u);
}

TEST(CompactionStore, AMergeFromThePreviousWriterStillIdentifiesItsRankedInputs) {
    // A previous binary can read a new segment and merge it. Its lineage
    // records the original identity fields, without either order field.
    TempDir dir;
    {
        ob::ColumnarStore store(dir.str());
        const auto a = written(dir.str(), "A", {{kBase + 1, 1}}, {77, 1, 10, 1});
        const auto b = written(dir.str(), "A", {{kBase + 2, 2}}, {77, 1, 20, 2});
        // A writer that did record a rank distinguishes otherwise identical inputs.
        auto other = a;
        other.write_order = b.write_order;
        ASSERT_NE(a.write_order, b.write_order);
        EXPECT_FALSE(ob::SegmentInput::of(a).names(other));
        auto old = ob::SegmentInput::of(a);
        old.write_order = 0;
        EXPECT_TRUE(old.names(a));
        ++other.wal_byte_offset;
        EXPECT_FALSE(old.names(other));
        ASSERT_EQ(store.merge_segments({a, b}), 0u);
        auto out = merged(store, dir.str(), {a, b});
        ASSERT_TRUE(rename_to_segment(out));
        const auto path = out.dir_path + "/meta.json";
        std::ifstream in(path);
        std::string json(std::istreambuf_iterator<char>(in), {});
        for (const char* key : {",\"write_order\":", ",\"order\":", ",\"order\":"}) {
            const auto pos = json.find(key);
            ASSERT_NE(pos, std::string::npos);
            const auto end = json.find(',', pos + 1);
            ASSERT_NE(end, std::string::npos);
            json.erase(pos, end - pos);
        }
        std::ofstream(path, std::ios::trunc) << json;
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.segment_count(), 1u);
    EXPECT_EQ(reopened.last_rebuild_removed().superseded, 2u);
    EXPECT_TRUE(same_rows(delivered(reopened, "A"), {row_at(kBase + 1, 1), row_at(kBase + 2, 2)}));
}

TEST(CompactionStore, ARebuildRemovesTheInputsItFindsBesideTheirMergedSegment) {
    // In every format: a merged segment of 4 taken for one of 2 would be short of its rows (#250).
    for (const uint32_t format : {ob::kColumnarFormatV2, ob::kColumnarFormatV3, ob::kColumnarFormatV4}) {
        SCOPED_TRACE(format);
        g_format = format;
        TempDir dir;
        std::vector<ob::SnapshotRow> rows_before;
        {
            ob::ColumnarStore store(dir.str());
            const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}}, {77, 1, 10, 1});
            const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}}, {77, 1, 20, 2});
            const auto keep = written(dir.str(), "A", {{kBase + 7 * kSec, 7}}, {77, 1, 70, 3});
            store.merge_segments({a, b, keep});
            rows_before = delivered(store, "A");
            auto out = merged(store, dir.str(), {a, b});
            // Published, and the process gone before it removed the inputs.
            ASSERT_TRUE(rename_to_segment(out));
        }
        ob::ColumnarStore reopened(dir.str());
        reopened.open_existing();
        EXPECT_EQ(reopened.segment_count(), 2u);
        EXPECT_EQ(reopened.last_rebuild_removed().superseded, 2u);
        EXPECT_TRUE(same_rows(delivered(reopened, "A"), rows_before))
            << "a row the merge and its inputs both held was delivered twice, or not at all";
        // And the merged segment is read back as written: its own counts, not an input's.
        const auto index = reopened.index();
        ASSERT_EQ(index.size(), 2u);
        EXPECT_EQ(index[0].row_count, 2u);
        EXPECT_EQ(index[0].merge_level, 1u);
        EXPECT_EQ(index[0].seal_epoch, 2u);
        EXPECT_EQ(index[0].wal_byte_offset, 20u);
    }
    g_format = ob::kColumnarFormatVersion;
}

TEST(CompactionStore, ARebuildKeepsASegmentThatTookAnInputsName) {
    TempDir dir;
    std::string name;
    {
        ob::ColumnarStore store(dir.str());
        const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}}, {77, 1, 10, 1});
        const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}}, {77, 1, 20, 2});
        store.merge_segments({a, b});
        auto out = merged(store, dir.str(), {a, b});
        ASSERT_TRUE(rename_to_segment(out));
        // The inputs removed, as the merge does - and then a later seal whose rows span what a's
        // did, so its directory has a's name and its own epoch.
        fs::remove_all(a.dir_path);
        fs::remove_all(b.dir_path);
        const auto later = written(dir.str(), "A", {{kBase + 1 * kSec, 100}}, {77, 2, 5, 9});
        ASSERT_EQ(later.dir_path, a.dir_path);
        name = later.dir_path;
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.last_rebuild_removed().superseded, 0u)
        << "a segment written after the merge was removed for the name it shares with an input";
    EXPECT_TRUE(fs::exists(name + "/meta.json"));
    EXPECT_EQ(reopened.segment_count(), 2u);
    EXPECT_EQ(delivered(reopened, "A").size(), 3u);
}

TEST(CompactionStore, OnlyAMergesOwnNameAtASegmentsDepthIsAWorkingDirectory) {
    using ob::ColumnarStore;
    EXPECT_TRUE(ColumnarStore::is_compacting_dir("1790000000_1790000001_7.compacting"));
    EXPECT_FALSE(ColumnarStore::is_compacting_dir("X.compacting"));
    EXPECT_FALSE(ColumnarStore::is_compacting_dir("1_2.compacting"));
    EXPECT_FALSE(ColumnarStore::is_compacting_dir("1_2_x.compacting"));
    EXPECT_FALSE(ColumnarStore::is_compacting_dir("1__2.compacting"));
    EXPECT_FALSE(ColumnarStore::is_compacting_dir(".compacting"));

    // A symbol and an exchange a client named like one: their rows stay through a rebuild.
    TempDir dir;
    {
        ob::ColumnarStore store(dir.str());
        ob::ColumnarStore writer(dir.str(), ob::ColumnarStore::kDefaultSegmentDurationNs,
                                 ob::ColumnarStore::OwnIndex::kNo);
        writer.set_symbol_exchange("X.compacting", "1_2_3.compacting");
        writer.append(row_at(kBase + 1 * kSec, 1));
        ASSERT_TRUE(writer.flush_segment().has_value());
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.segment_count(), 1u)
        << "a symbol whose name ends like a working directory was removed with its rows";
    EXPECT_EQ(reopened.last_rebuild_removed().staging, 0u);
}

TEST(CompactionStore, ARebuildKeepsTheInputsOfAMergedSegmentWhoseColumnsAreShort) {
    for (const uint32_t format : {ob::kColumnarFormatV2, ob::kColumnarFormatV3, ob::kColumnarFormatV4}) {
        SCOPED_TRACE(format);
        g_format = format;
        TempDir dir;
        std::vector<ob::SnapshotRow> rows_before;
        std::string merged_dir;
        {
            ob::ColumnarStore store(dir.str());
            const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}}, {77, 1, 10, 1});
            const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}}, {77, 1, 20, 2});
            store.merge_segments({a, b});
            rows_before = delivered(store, "A");
            auto out = merged(store, dir.str(), {a, b});
            ASSERT_TRUE(rename_to_segment(out));
            merged_dir = out.dir_path;
        }
        // What a storage that did not keep what it acknowledged leaves: the merged segment's timestamps
        // short of its rows.
        shorten_timestamps(merged_dir);
        ob::ColumnarStore reopened(dir.str());
        reopened.open_existing();
        EXPECT_EQ(reopened.last_rebuild_removed().superseded, 0u)
            << "the inputs of a merged segment short of its rows were removed";
        EXPECT_EQ(reopened.last_rebuild_removed().short_merges, 1u);
        EXPECT_FALSE(fs::exists(merged_dir)) << "the short merged segment was kept";
        EXPECT_TRUE(same_rows(delivered(reopened, "A"), rows_before));
    }
    g_format = ob::kColumnarFormatVersion;
}

TEST(CompactionStore, AShortMergedSegmentWhoseInputsAreGoneIsKept) {
    for (const uint32_t format : {ob::kColumnarFormatV2, ob::kColumnarFormatV3, ob::kColumnarFormatV4}) {
        SCOPED_TRACE(format);
        g_format = format;
        TempDir dir;
        std::string merged_dir;
        {
            ob::ColumnarStore store(dir.str());
            const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}}, {77, 1, 10, 1});
            const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}}, {77, 1, 20, 2});
            store.merge_segments({a, b});
            auto out = merged(store, dir.str(), {a, b});
            ASSERT_TRUE(rename_to_segment(out));
            merged_dir = out.dir_path;
            // A merge that finished: its inputs removed.
            fs::remove_all(a.dir_path);
            fs::remove_all(b.dir_path);
        }
        shorten_timestamps(merged_dir);
        ob::ColumnarStore reopened(dir.str());
        reopened.open_existing();
        EXPECT_TRUE(fs::exists(merged_dir + "/meta.json"))
            << "the only copy of its rows was removed for one short column";
        EXPECT_EQ(reopened.last_rebuild_removed().short_merges, 0u);
        EXPECT_EQ(reopened.segment_count(), 1u);
    }
    g_format = ob::kColumnarFormatVersion;
}

TEST(CompactionStore, ARebuildTellsAnInputFromEveryMergedSegmentThatNamesItsPath) {
    TempDir dir;
    std::vector<ob::SnapshotRow> rows_before;
    {
        ob::ColumnarStore store(dir.str());
        // A first merge, its inputs gone as a merge leaves them...
        const auto a = written(dir.str(), "A", {{kBase + 1 * kSec, 1}}, {77, 1, 10, 1});
        const auto b = written(dir.str(), "A", {{kBase + 2 * kSec, 2}}, {77, 1, 20, 2});
        store.merge_segments({a, b});
        auto first = merged(store, dir.str(), {a, b});
        ASSERT_TRUE(rename_to_segment(first));
        store.replace_segments({a, b}, first, [](ob::SegmentMeta&) { return true; });
        fs::remove_all(a.dir_path);
        fs::remove_all(b.dir_path);
        // ...then later segments that took the same names, merged in turn, and the process gone
        // before their removal.
        const auto a2 = written(dir.str(), "A", {{kBase + 1 * kSec, 100}}, {77, 2, 30, 3});
        const auto b2 = written(dir.str(), "A", {{kBase + 2 * kSec, 200}}, {77, 2, 40, 4});
        ASSERT_EQ(a2.dir_path, a.dir_path);
        store.merge_segments({a2, b2});
        auto second = merged(store, dir.str(), {a2, b2});
        const fs::path from(second.dir_path);
        const fs::path to = from.parent_path() / (std::to_string(second.start_ts_ns) + "_" +
                                                  std::to_string(second.end_ts_ns) + "_merged2");
        fs::rename(from, to);
        rows_before = delivered(store, "A");   // a2 and b2, indexed; the first merge
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.last_rebuild_removed().superseded, 2u)
        << "an input one merged segment names was kept because another names its path too";
    EXPECT_EQ(delivered(reopened, "A").size(), rows_before.size());
}

TEST(CompactionStore, AnInputIsComparedWithTheRangeItWasMergedWith) {
    TempDir dir;
    std::string input_dir;
    {
        ob::ColumnarStore store(dir.str());
        const auto a = written(dir.str(), "A", {{kBase + 5 * kSec, 1}}, {77, 1, 10, 1});
        const auto b = written(dir.str(), "A", {{kBase + 6 * kSec, 2}}, {77, 1, 20, 2});
        store.merge_segments({a, b});
        auto out = merged(store, dir.str(), {a, b});
        ASSERT_TRUE(rename_to_segment(out));
        input_dir = a.dir_path;
    }
    // The input's meta.json as a build before #166 left it, whose repair the merge's process made
    // in memory only: a range from the start of its hour, and no word that it is the rows'.
    {
        std::ifstream f(input_dir + "/meta.json");
        std::string json((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
        const std::string rows = ",\"time_range\":\"rows\"";
        ASSERT_NE(json.find(rows), std::string::npos) << json;
        json.erase(json.find(rows), rows.size());
        const std::string start = "\"start_ts_ns\":" + std::to_string(kBase + 5 * kSec);
        const uint64_t hour = (kBase / (3600 * kSec)) * (3600 * kSec);
        ASSERT_NE(json.find(start), std::string::npos) << json;
        json.replace(json.find(start), start.size(), "\"start_ts_ns\":" + std::to_string(hour));
        std::ofstream(input_dir + "/meta.json", std::ios::trunc) << json;
    }
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    EXPECT_EQ(reopened.last_rebuild_removed().superseded, 2u)
        << "an input compared with the range its old meta.json says, rather than its rows', stayed";
    EXPECT_FALSE(fs::exists(input_dir));
    EXPECT_EQ(delivered(reopened, "A").size(), 2u);
}

TEST(CompactionStore, AChainOfManyGenerationsIsReleasedWithoutRecursion) {
    // What a scan that outlived a million publications holds: the start of a chain of every
    // generation since. Released by recursion, this is a million nested destructors on that scan's
    // thread; released a link at a time, it is one.
    auto head = std::make_shared<ob::detail::ReaderGeneration>();
    auto tail = head;
    for (int i = 0; i < 1'000'000; ++i) {
        auto link = std::make_shared<ob::detail::ReaderGeneration>();
        tail->next = link;
        tail = std::move(link);
    }
    std::weak_ptr<ob::detail::ReaderGeneration> last = tail;
    tail.reset();
    head.reset();
    EXPECT_TRUE(last.expired()) << "a generation at the end of the chain outlived its release";
}

TEST(CompactionStore, AMergedSegmentSaysTheLevelsOfItsInputsRows) {
    // #47: a scan whose filter names sides or levels skips a segment by the levels its meta.json says
    // it holds. A merge writes its segment through the seal's path, so it says the levels of its
    // rows - its inputs' together - and is skipped on the same proof, before a restart and after it.
    TempDir dir;
    const auto skipped_by_its_levels = [](const ob::SegmentMeta& m) {
        ob::RowFilter bids{};
        bids.side_lo = ob::SIDE_BID;
        bids.side_hi = ob::SIDE_BID;
        EXPECT_TRUE(ob::ColumnarStore::cannot_hold(m, bids)) << "a segment of asks alone, read for the bids";
        ob::RowFilter level3{};
        level3.level_lo = 3;
        level3.level_hi = 3;
        EXPECT_TRUE(ob::ColumnarStore::cannot_hold(m, level3)) << "a level none of its inputs had";
        ob::RowFilter level7{};
        level7.level_lo = 7;
        level7.level_hi = 7;
        EXPECT_FALSE(ob::ColumnarStore::cannot_hold(m, level7)) << "a level one of its inputs had";
    };
    const auto at_levels = [&](uint64_t ts, const std::vector<uint16_t>& levels) {
        ob::ColumnarStore writer(dir.str(), ob::ColumnarStore::kDefaultSegmentDurationNs,
                                 ob::ColumnarStore::OwnIndex::kNo);
        writer.set_symbol_exchange("A", "EX");
        writer.set_wal_position(77, 1, 0);
        for (const uint16_t level : levels) writer.append(row_at(ts, 100 + level, level));
        auto meta = writer.flush_segment();
        EXPECT_TRUE(meta.has_value());
        return meta.value_or(ob::SegmentMeta{});
    };
    std::vector<ob::SnapshotRow> before;
    {
        ob::ColumnarStore store(dir.str());
        const auto a = at_levels(kBase + 1 * kSec, {1, 2});
        const auto b = at_levels(kBase + 2 * kSec, {2, 7});
        const auto later = at_levels(kBase + 3 * kSec, {1, 2, 7});
        store.merge_segments({a, b, later});
        before = store.book_at_by_price(kBase + 10 * kSec, "A", "EX").rows;
        ASSERT_EQ(before.size(), 3u);

        auto out = merged(store, dir.str(), {a, b});
        ASSERT_NE(out.levels, nullptr) << "a merged segment says nothing of its levels";
        EXPECT_EQ(ob::LevelSet::count(out.levels->bid), 0u);
        EXPECT_EQ(ob::LevelSet::count(out.levels->ask), 3u);
        for (const uint16_t level : {1, 2, 7}) {
            EXPECT_TRUE(out.levels->has(ob::SIDE_ASK, level)) << "level " << level;
        }
        ASSERT_EQ(store.replace_segments({a, b}, out, rename_to_segment).outcome,
                  ob::ColumnarStore::Replaced::kYes);
        EXPECT_TRUE(same_rows(store.book_at_by_price(kBase + 10 * kSec, "A", "EX").rows, before));
        skipped_by_its_levels(out);
    }
    // The inputs are still on the disk, as after a crash before their removal; the rebuild removes
    // them, and what is left is read from the merged segment's meta.json.
    ob::ColumnarStore reopened(dir.str());
    reopened.open_existing();
    ASSERT_EQ(reopened.last_rebuild_removed().superseded, 2u);
    EXPECT_TRUE(same_rows(reopened.book_at_by_price(kBase + 10 * kSec, "A", "EX").rows, before));
    size_t merged_found = 0;
    for (const auto& m : reopened.segments_of("A.EX")) {
        if (m.start_ts_ns != kBase + 1 * kSec) continue;   // the merged one: its inputs' earliest
        ++merged_found;
        ASSERT_NE(m.levels, nullptr) << "the merged segment's levels did not survive its meta.json";
        skipped_by_its_levels(m);
    }
    EXPECT_EQ(merged_found, 1u);
}
