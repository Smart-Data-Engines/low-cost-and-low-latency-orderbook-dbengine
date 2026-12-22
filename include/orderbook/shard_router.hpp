#pragma once

// ── ShardRouter — client-side shard routing ──────────────────────────────────
//
// Routes operations (INSERT, MINSERT, SELECT, FLUSH) to the correct shard
// based on a locally-cached ShardMap fetched from etcd.  Maintains TCP
// connections to all shards and handles migration retries transparently.

#include "orderbook/client.hpp"
#include "orderbook/coordinator.hpp"
#include "orderbook/shard_map.hpp"

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace ob {

// ── Shard router configuration ────────────────────────────────────────────────

struct ShardRouterConfig {
    std::vector<std::string> coordinator_endpoints;  // etcd endpoints
    std::string cluster_prefix{"/ob/"};
    double connect_timeout_sec{5.0};
    double read_timeout_sec{10.0};
    double health_check_interval_sec{2.0};
    bool   compress{false};

    // Credentials and transport, carried to every shard's ClientConfig by copy_client_access().
    std::string auth_identity;
    std::string auth_secret;
    bool        tls{false};
    std::string tls_ca_file;
    bool        tls_verify{true};
};

// ── ShardRouter ───────────────────────────────────────────────────────────────

/// Client-side component responsible for routing operations to the correct
/// shard.  Maintains a local ShardMap copy and TCP connections to all shards.
class ShardRouter {
public:
    explicit ShardRouter(ShardRouterConfig config);
    ~ShardRouter();

    ShardRouter(const ShardRouter&) = delete;
    ShardRouter& operator=(const ShardRouter&) = delete;

    /// Initialize: fetch ShardMap from etcd, build hash ring, connect to shards.
    Result<void> initialize();

    /// Close all connections and stop background threads.
    void close();

    // ── Routing ───────────────────────────────────────────────────────

    /// Resolve the shard owning a symbol.  ~200ns (unordered_map lookup).
    /// Returns an empty ID for an invalid exchange or an empty ring.
    std::string resolve_shard(std::string_view symbol,
                              std::string_view exchange) const;

    /// Get the TCP client for a given shard.  Returns nullptr if unknown.
    OrderbookClient* get_client(const std::string& shard_id);

    /// Get a multi-master client for a given shard (round-robin).
    /// Returns nullptr if no mm_nodes are configured for this shard.
    OrderbookClient* get_client_mm(const std::string& shard_id);

    // ── Routed operations ─────────────────────────────────────────────

    /// `event_time_ns` is forwarded to the owning shard's client, which asks that node whether it
    /// can store one and refuses without sending if it cannot (#105).
    Result<void> insert(std::string_view symbol, std::string_view exchange,
                        Side side, int64_t price, uint64_t qty,
                        uint32_t count = 1,
                        std::optional<uint64_t> event_time_ns = std::nullopt);

    Result<void> minsert(std::string_view symbol, std::string_view exchange,
                         Side side, const Level* levels, size_t n_levels,
                         std::optional<uint64_t> event_time_ns = std::nullopt);

    /// Routed exactly as `minsert()`: one side of one symbol's book, on the shard that owns it.
    Result<void> replace_side(std::string_view symbol, std::string_view exchange,
                              Side side, const Level* levels, size_t n_levels,
                              std::optional<uint64_t> event_time_ns = std::nullopt);

    Result<void> flush();

    Result<QueryResult> query(std::string_view sql);

    Result<bool> ping();

    // ── Map access ────────────────────────────────────────────────────

    /// Return a snapshot of the current ShardMap.
    ShardMap shard_map() const;

    /// Force-refresh the ShardMap from etcd.
    Result<void> refresh_shard_map();

    /// Get the round-robin counter for a shard (for testing).
    uint64_t rr_counter(const std::string& shard_id) const;

    /// Get the number of mm_clients for a shard (for testing).
    size_t mm_client_count(const std::string& shard_id) const;

private:
    ShardRouterConfig config_;
    std::unique_ptr<CoordinatorClient> coordinator_;

    mutable std::mutex mtx_;
    ShardMap shard_map_;
    ConsistentHashRing hash_ring_;

    /// TCP connections per shard: shard_id → OrderbookClient
    std::unordered_map<std::string, std::unique_ptr<OrderbookClient>> clients_;

    /// Multi-master clients per shard: shard_id → vector of OrderbookClient
    std::unordered_map<std::string, std::vector<std::unique_ptr<OrderbookClient>>> mm_clients_;

    /// Round-robin counters per shard (for multi-master routing)
    mutable std::unordered_map<std::string, std::atomic<uint64_t>> rr_counters_;

    // Background watch thread
    std::thread watch_thread_;
    std::atomic<bool> running_{false};

    // Internal helpers
    void watch_loop();
    void update_connections(const ShardMap& new_map);
    std::string build_symbol_key(std::string_view symbol,
                                 std::string_view exchange) const;

    /// An empty vector leaves routing to the fallback. A dotted exchange forbids any lookup.
    std::optional<std::vector<std::string>> extract_symbols_from_sql(std::string_view sql) const;

    /// Send operation. SYMBOL_MOVING, SYMBOL_MIGRATED and NOT_OWNER are tried again for up to 10 s
    /// (#196): the first on the same shard, the other two where the map, read again, says.
    template<typename F>
    auto execute_with_migration_retry(const std::string& symbol_key, F&& fn)
        -> decltype(fn(std::declval<OrderbookClient&>()));

    /// A write of one symbol's levels - `minsert()` and `replace_side()` - on the node it goes to:
    /// a multi-master shard's node in turn, or the owner with the migration retry.
    template<typename F>
    Result<void> route_levels_write(std::string_view symbol, std::string_view exchange, F&& write);

    /// Assign an unknown symbol via consistent hashing.
    std::string assign_unknown_symbol(const std::string& symbol_key);
};

} // namespace ob
