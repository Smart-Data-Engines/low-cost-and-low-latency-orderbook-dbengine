// ── ShardRouter — client-side shard routing implementation ───────────────────

#include "orderbook/shard_router.hpp"
#include "orderbook/net.hpp"
#include "orderbook/loop_guard.hpp"
#include "orderbook/thread_boundary.hpp"
#include "exchange_name.hpp"
#include "orderbook/logger.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <regex>

namespace ob {

// ── Constructor / Destructor ─────────────────────────────────────────────────

ShardRouter::ShardRouter(ShardRouterConfig config)
    : config_(std::move(config))
{}

ShardRouter::~ShardRouter() {
    close();
}

// ── 11.3  initialize() ──────────────────────────────────────────────────────

Result<void> ShardRouter::initialize() {
    OB_LOG_INFO("shard_router", "Initializing router with %zu etcd endpoints",
                config_.coordinator_endpoints.size());

    // Connect to etcd
    CoordinatorConfig coord_cfg;
    coord_cfg.endpoints      = config_.coordinator_endpoints;
    coord_cfg.cluster_prefix = config_.cluster_prefix;
    coord_cfg.node_id        = "shard_router";

    coordinator_ = std::make_unique<CoordinatorClient>(coord_cfg);
    if (!coordinator_->connect()) {
        OB_LOG_WARN("shard_router", "etcd unreachable, starting with empty shard map");
    }

    // Fetch initial ShardMap
    auto refresh_res = refresh_shard_map();
    // Even if refresh fails, we continue with an empty map (etcd may be down)

    OB_LOG_INFO("shard_router", "Connected to %zu shards, map version=%lu",
                clients_.size(), static_cast<unsigned long>(shard_map_.version));

    // Start background watch thread
    running_.store(true, std::memory_order_release);
    watch_thread_ = std::thread([this] {
        run_thread_body("shard_router", "watch_loop", [this] { watch_loop(); });
    });
    name_thread(watch_thread_, "ob-router-watch");

    return Result<void>::ok();
}

// ── 11.3  close() ────────────────────────────────────────────────────────────

void ShardRouter::close() {
    bool was_running = running_.exchange(false, std::memory_order_acq_rel);
    if (was_running && watch_thread_.joinable()) {
        watch_thread_.join();
    }

    std::lock_guard<std::mutex> lock(mtx_);
    for (auto& [id, client] : clients_) {
        if (client && client->connected()) {
            client->disconnect();
        }
    }
    clients_.clear();

    for (auto& [id, mm_vec] : mm_clients_) {
        for (auto& client : mm_vec) {
            if (client && client->connected()) {
                client->disconnect();
            }
        }
    }
    mm_clients_.clear();
    rr_counters_.clear();

    if (coordinator_) {
        coordinator_->disconnect();
    }

    OB_LOG_INFO("shard_router", "Router closed");
}

// ── 11.3  update_connections() ───────────────────────────────────────────────

void ShardRouter::update_connections(const ShardMap& new_map) {
    // Determine which shards to add and remove
    size_t added = 0, removed = 0;

    // Remove clients for shards no longer in the map
    for (auto it = clients_.begin(); it != clients_.end(); ) {
        if (new_map.shards.find(it->first) == new_map.shards.end()) {
            if (it->second && it->second->connected()) {
                it->second->disconnect();
            }
            it = clients_.erase(it);
            ++removed;
        } else {
            ++it;
        }
    }

    // Remove mm_clients for shards no longer in the map
    for (auto it = mm_clients_.begin(); it != mm_clients_.end(); ) {
        if (new_map.shards.find(it->first) == new_map.shards.end()) {
            for (auto& client : it->second) {
                if (client && client->connected()) {
                    client->disconnect();
                }
            }
            // The counter by the key before the entry goes: erasing first read the key through the
            // iterator erase() had just returned - the next entry's, or end().
            rr_counters_.erase(it->first);
            it = mm_clients_.erase(it);
        } else {
            ++it;
        }
    }

    // A shard whose address changed - its group's primary is another node now - is connected to
    // again, at the new one (#175).
    for (auto it = clients_.begin(); it != clients_.end(); ) {
        const auto was = shard_map_.shards.find(it->first);
        const auto now = new_map.shards.find(it->first);
        if (was != shard_map_.shards.end() && now != new_map.shards.end() &&
            was->second.address != now->second.address) {
            OB_LOG_INFO("shard_router", "Shard %s moved from %s to %s; connecting again",
                        it->first.c_str(), was->second.address.c_str(),
                        now->second.address.c_str());
            if (it->second && it->second->connected()) it->second->disconnect();
            it = clients_.erase(it);
            ++removed;
        } else {
            ++it;
        }
    }

    // Add clients for new shards
    for (const auto& [shard_id, node] : new_map.shards) {
        if (clients_.find(shard_id) != clients_.end()) continue;
        if (node.status == ShardStatus::DRAINING) continue;

        // Parse address "host:port"
        ClientConfig cc;
        cc.connect_timeout_sec = config_.connect_timeout_sec;
        cc.read_timeout_sec    = config_.read_timeout_sec;
        cc.compress            = config_.compress;
        cc.unix_socket         = {};   // every node is dialled at its address (#52)
        cc.rings               = {};   // and so is not on this host's socket
        copy_client_access(config_, cc);

        // "host:port", an IPv6 host in brackets; a host alone is on 9090.
        if (!net::split_host_port(node.address, cc.host, cc.port)) {
            cc.host = node.address;
            cc.port = 9090;
        }

        auto client = std::make_unique<OrderbookClient>(std::move(cc));
        auto res = client->connect();
        if (res) {
            clients_[shard_id] = std::move(client);
            ++added;
        } else {
            OB_LOG_WARN("shard_router", "Failed to connect to shard=%s at %s",
                        shard_id.c_str(), node.address.c_str());
        }
    }

    // Update mm_clients for shards with mm_nodes
    for (const auto& [shard_id, node] : new_map.shards) {
        if (node.mm_nodes.empty()) {
            // No mm_nodes — remove any existing mm_clients for this shard
            mm_clients_.erase(shard_id);
            continue;
        }

        // Rebuild mm_clients for this shard
        auto& mm_vec = mm_clients_[shard_id];
        // Disconnect existing
        for (auto& client : mm_vec) {
            if (client && client->connected()) {
                client->disconnect();
            }
        }
        mm_vec.clear();

        // Initialize round-robin counter if not present
        if (rr_counters_.find(shard_id) == rr_counters_.end()) {
            rr_counters_[shard_id].store(0, std::memory_order_relaxed);
        }

        for (const auto& mm : node.mm_nodes) {
            ClientConfig cc;
            cc.connect_timeout_sec = config_.connect_timeout_sec;
            cc.read_timeout_sec    = config_.read_timeout_sec;
            cc.compress            = config_.compress;
            cc.unix_socket         = {};   // every node is dialled at its address (#52)
            cc.rings               = {};   // and so is not on this host's socket
            copy_client_access(config_, cc);

            // "host:port", an IPv6 host in brackets; a host alone is on 9090.
            if (!net::split_host_port(mm.address, cc.host, cc.port)) {
                cc.host = mm.address;
                cc.port = 9090;
            }

            auto client = std::make_unique<OrderbookClient>(std::move(cc));
            auto res = client->connect();
            if (res) {
                mm_vec.push_back(std::move(client));
            } else {
                OB_LOG_WARN("shard_router", "Failed to connect to mm node=%u in shard=%s at %s",
                            mm.node_id, shard_id.c_str(), mm.address.c_str());
                // Push nullptr to maintain index alignment
                mm_vec.push_back(nullptr);
            }
        }

        OB_LOG_INFO("shard_router", "Updated mm_clients for shard=%s: %zu nodes",
                    shard_id.c_str(), mm_vec.size());
    }

    if (added > 0 || removed > 0) {
        OB_LOG_INFO("shard_router", "Updating connections: added=%zu removed=%zu",
                    added, removed);
    }
}

// ── 11.3  watch_loop() ──────────────────────────────────────────────────────

void ShardRouter::watch_loop() {
    // One refresh is the unit, and an abandoned one costs an interval: the cached map keeps
    // serving, which is what this loop already does on a failed refresh. Without this the thread
    // ends and the map goes stale for ever while this client keeps routing by it.
    //
    // No registry: this runs in the caller's process and the one that owns a metrics registry is
    // the server, so the log line is the whole report.
    LoopGuard guard{"shard_router", "a shard-map refresh", nullptr};
    using clock = std::chrono::steady_clock;
    auto interval = std::chrono::milliseconds(
        static_cast<int64_t>(config_.health_check_interval_sec * 1000));

    while (running_.load(std::memory_order_acquire)) {
        auto deadline = clock::now() + interval;
        while (clock::now() < deadline) {
            if (!running_.load(std::memory_order_acquire)) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }

        try {
            OB_LOG_DEBUG("shard_router", "Watch loop: checking for shard map updates");
            refresh_shard_map();  // ignore errors — keep using cached map
            guard.ok();
        } catch (const std::exception& e) {
            guard.caught(e);
        }
    }
}

// ── 11.3  refresh_shard_map() ────────────────────────────────────────────────

Result<void> ShardRouter::refresh_shard_map() {
    // From etcd, where the shards write it (#175). This read nothing and answered success, so a
    // router built from coordinator endpoints routed every symbol to the empty shard id: "shard
    // unreachable" for every write, "no shards available" for every query.
    if (!coordinator_) return Result<void>::err(OB_ERR_IO, "no coordinator");
    if (!coordinator_->is_connected() && !coordinator_->connect()) {
        OB_LOG_WARN("shard_router", "etcd unreachable, using cached shard map version=%lu",
                    static_cast<unsigned long>(shard_map().version));
        return Result<void>::err(OB_ERR_IO, "etcd unreachable");
    }
    const std::string key = config_.cluster_prefix + "shard_map";
    CoordinatorClient::KeyValue kv;
    const auto read = coordinator_->get(key, kv);
    if (read == CoordinatorClient::KeyRead::Unavailable) {
        return Result<void>::err(OB_ERR_IO, "the shard map could not be read");
    }
    if (read == CoordinatorClient::KeyRead::Absent) {
        OB_LOG_WARN("shard_router", "No shard map in etcd yet (%s): no shard has joined", key.c_str());
        return Result<void>::ok();
    }
    ShardMap map;
    std::string error;
    if (!ShardMap::from_json(kv.value, map, error)) {
        OB_LOG_WARN("shard_router", "The shard map in etcd does not parse (%s); keeping version %lu",
                    error.c_str(), static_cast<unsigned long>(shard_map().version));
        return Result<void>::err(OB_ERR_INVALID_ARG, "unparseable shard map");
    }

    std::lock_guard<std::mutex> lock(mtx_);
    const uint64_t was = shard_map_.version;
    // Every refresh, not only a new version: a shard this router could not reach last time is
    // tried again.
    update_connections(map);
    hash_ring_ = ring_of(map);
    shard_map_ = std::move(map);
    if (shard_map_.version != was) {
        OB_LOG_INFO("shard_router", "Shard map version %lu: %zu shard(s), %zu connected",
                    static_cast<unsigned long>(shard_map_.version), shard_map_.shards.size(),
                    clients_.size());
    }
    return Result<void>::ok();
}

// ── 11.3  shard_map() ────────────────────────────────────────────────────────

ShardMap ShardRouter::shard_map() const {
    std::lock_guard<std::mutex> lock(mtx_);
    return shard_map_;
}

// ── 11.4  build_symbol_key() ─────────────────────────────────────────────────

std::string ShardRouter::build_symbol_key(std::string_view symbol,
                                           std::string_view exchange) const {
    std::string key;
    key.reserve(symbol.size() + 1 + exchange.size());
    key.append(symbol);
    key.push_back('.');
    key.append(exchange);
    return key;
}

// ── 11.4  resolve_shard() ────────────────────────────────────────────────────

std::string ShardRouter::resolve_shard(std::string_view symbol,
                                        std::string_view exchange) const {
    if (dotted_exchange(exchange)) return {};
    std::string key = build_symbol_key(symbol, exchange);

    std::lock_guard<std::mutex> lock(mtx_);

    // Fast path: direct lookup in assignments map
    auto it = shard_map_.assignments.find(key);
    if (it != shard_map_.assignments.end()) {
        OB_LOG_DEBUG("shard_router", "Route symbol=%s → shard=%s (direct)",
                     key.c_str(), it->second.c_str());
        return it->second;
    }

    // Fallback: consistent hashing
    std::string shard_id = hash_ring_.lookup(key);
    OB_LOG_DEBUG("shard_router", "Route symbol=%s → shard=%s (hash ring)",
                 key.c_str(), shard_id.c_str());
    return shard_id;
}

// ── 11.4  get_client() ──────────────────────────────────────────────────────

OrderbookClient* ShardRouter::get_client(const std::string& shard_id) {
    // Note: caller must hold mtx_ or call from a context where clients_ is stable
    auto it = clients_.find(shard_id);
    if (it != clients_.end() && it->second) {
        OB_LOG_DEBUG("shard_router", "Get client for shard=%s", shard_id.c_str());
        return it->second.get();
    }
    OB_LOG_DEBUG("shard_router", "No client for shard=%s", shard_id.c_str());
    return nullptr;
}

// ── get_client_mm() — round-robin multi-master routing ───────────────────────

OrderbookClient* ShardRouter::get_client_mm(const std::string& shard_id) {
    auto it = mm_clients_.find(shard_id);
    if (it == mm_clients_.end() || it->second.empty()) {
        OB_LOG_DEBUG("shard_router", "No mm_clients for shard=%s, falling back to primary",
                     shard_id.c_str());
        return nullptr;
    }

    auto& clients_vec = it->second;
    auto& counter = rr_counters_[shard_id];
    uint64_t idx = counter.fetch_add(1, std::memory_order_relaxed);
    size_t vec_size = clients_vec.size();

    // Try round-robin, skip nullptr (failed connections)
    for (size_t attempt = 0; attempt < vec_size; ++attempt) {
        size_t pos = static_cast<size_t>((idx + attempt) % vec_size);
        auto& client = clients_vec[pos];
        if (client && client->connected()) {
            OB_LOG_DEBUG("shard_router", "MM routing shard=%s -> node index=%zu",
                         shard_id.c_str(), pos);
            return client.get();
        }
    }

    OB_LOG_WARN("shard_router", "All mm_clients unavailable for shard=%s",
                shard_id.c_str());
    return nullptr;
}

// ── rr_counter() — for testing ───────────────────────────────────────────────

uint64_t ShardRouter::rr_counter(const std::string& shard_id) const {
    auto it = rr_counters_.find(shard_id);
    if (it != rr_counters_.end()) {
        return it->second.load(std::memory_order_relaxed);
    }
    return 0;
}

// ── mm_client_count() — for testing ──────────────────────────────────────────

size_t ShardRouter::mm_client_count(const std::string& shard_id) const {
    auto it = mm_clients_.find(shard_id);
    if (it != mm_clients_.end()) {
        return it->second.size();
    }
    return 0;
}

// ── 11.6  execute_with_migration_retry() ─────────────────────────────────────

template<typename F>
auto ShardRouter::execute_with_migration_retry(const std::string& symbol_key,
                                                F&& fn)
    -> decltype(fn(std::declval<OrderbookClient&>())) {
    using R = decltype(fn(std::declval<OrderbookClient&>()));

    // Resolve shard and get client
    std::string shard_id;
    OrderbookClient* client = nullptr;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = shard_map_.assignments.find(symbol_key);
        if (it != shard_map_.assignments.end()) {
            shard_id = it->second;
        } else {
            shard_id = hash_ring_.lookup(symbol_key);
        }
        client = get_client(shard_id);
    }

    if (!client) {
        OB_LOG_ERROR("shard_router", "Shard unreachable: shard=%s symbol=%s",
                     shard_id.c_str(), symbol_key.c_str());
        return R::err(OB_ERR_IO, "shard " + shard_id + " unreachable for " + symbol_key);
    }

    auto result = fn(*client);
    if (result) return result;

    // Three answers are the routing's rather than the caller's, and are tried again for up to 10 s
    // (#196). SYMBOL_MOVING: the symbol's owner refuses its writes while it moves them, which is
    // milliseconds - the same shard again, after a pause that grows. SYMBOL_MIGRATED and NOT_OWNER:
    // this routing is older than the map - the shard a symbol left says one or the other, depending
    // on whether it has read the new map yet - so the map is read again and the write sent where it
    // now says; at once the first time, and after a pause from then on, because the shard the map
    // names may not have read it yet either.
    const auto routing_answer = [](const std::string& msg) {
        if (msg.find("SYMBOL_MOVING") != std::string::npos) return 1;
        if (msg.find("SYMBOL_MIGRATED") != std::string::npos ||
            msg.find("NOT_OWNER") != std::string::npos) {
            return 2;
        }
        return 0;
    };
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    auto pause = std::chrono::milliseconds(20);
    int refreshes = 0;
    for (;;) {
        const int kind = routing_answer(result.error_message());
        if (kind == 0) return result;
        if (std::chrono::steady_clock::now() >= deadline) {
            OB_LOG_WARN("shard_router", "%s for symbol=%s from shard %s for 10 s: giving up",
                        result.error_message().c_str(), symbol_key.c_str(), shard_id.c_str());
            return result;
        }
        if (kind == 1 || refreshes > 0) {
            OB_LOG_DEBUG("shard_router", "%s for symbol=%s from shard %s: again in %lld ms",
                         result.error_message().c_str(), symbol_key.c_str(), shard_id.c_str(),
                         static_cast<long long>(pause.count()));
            std::this_thread::sleep_for(pause);
            pause = std::min(pause * 2, std::chrono::milliseconds(200));
        }
        if (kind == 2) {
            OB_LOG_WARN("shard_router", "%s for symbol=%s from shard %s, refreshing map",
                        result.error_message().c_str(), symbol_key.c_str(), shard_id.c_str());
            ++refreshes;
            refresh_shard_map();
            std::lock_guard<std::mutex> lock(mtx_);
            auto it = shard_map_.assignments.find(symbol_key);
            if (it != shard_map_.assignments.end()) {
                shard_id = it->second;
            } else {
                shard_id = hash_ring_.lookup(symbol_key);
            }
            client = get_client(shard_id);
        }
        if (!client) {
            OB_LOG_ERROR("shard_router", "Shard unreachable after refresh: shard=%s symbol=%s",
                         shard_id.c_str(), symbol_key.c_str());
            return R::err(OB_ERR_IO, "shard " + shard_id + " unreachable after refresh");
        }
        result = fn(*client);
        if (result) return result;
    }
}

// ── 11.6  assign_unknown_symbol() ────────────────────────────────────────────

std::string ShardRouter::assign_unknown_symbol(const std::string& symbol_key) {
    std::lock_guard<std::mutex> lock(mtx_);

    std::string shard_id = hash_ring_.lookup(symbol_key);
    if (shard_id.empty()) return {};

    shard_map_.assignments[symbol_key] = shard_id;
    OB_LOG_INFO("shard_router", "Auto-assigning symbol=%s → shard=%s",
                symbol_key.c_str(), shard_id.c_str());
    return shard_id;
}

// ── 11.4  insert() ──────────────────────────────────────────────────────────

Result<void> ShardRouter::insert(std::string_view symbol,
                                  std::string_view exchange,
                                  Side side, int64_t price, uint64_t qty,
                                  uint32_t count,
                                  std::optional<uint64_t> event_time_ns) {
    if (dotted_exchange(exchange)) return Result<void>::err(OB_ERR_INVALID_ARG, kDottedExchange);
    std::string key = build_symbol_key(symbol, exchange);

    // Check if the shard has mm_nodes — use round-robin routing
    {
        std::lock_guard<std::mutex> lock(mtx_);
        std::string shard_id;
        auto it = shard_map_.assignments.find(key);
        if (it != shard_map_.assignments.end()) {
            shard_id = it->second;
        } else {
            shard_id = hash_ring_.lookup(key);
        }

        auto shard_it = shard_map_.shards.find(shard_id);
        if (shard_it != shard_map_.shards.end() && !shard_it->second.mm_nodes.empty()) {
            OrderbookClient* mm_client = get_client_mm(shard_id);
            if (mm_client) {
                return mm_client->insert(symbol, exchange, side, price, qty, count, event_time_ns);
            }
            // Fall through to normal routing if mm_client unavailable
        }
    }

    return execute_with_migration_retry(key,
        [&](OrderbookClient& c) {
            return c.insert(symbol, exchange, side, price, qty, count, event_time_ns);
        });
}

// ── 11.4  minsert() ─────────────────────────────────────────────────────────

Result<void> ShardRouter::minsert(std::string_view symbol,
                                   std::string_view exchange,
                                   Side side, const Level* levels,
                                   size_t n_levels,
                                   std::optional<uint64_t> event_time_ns) {
    return route_levels_write(symbol, exchange, [&](OrderbookClient& c) {
        return c.minsert(symbol, exchange, side, levels, n_levels, event_time_ns);
    });
}

Result<void> ShardRouter::replace_side(std::string_view symbol,
                                        std::string_view exchange,
                                        Side side, const Level* levels,
                                        size_t n_levels,
                                        std::optional<uint64_t> event_time_ns) {
    return route_levels_write(symbol, exchange, [&](OrderbookClient& c) {
        return c.replace_side(symbol, exchange, side, levels, n_levels, event_time_ns);
    });
}

template<typename F>
Result<void> ShardRouter::route_levels_write(std::string_view symbol, std::string_view exchange,
                                             F&& write) {
    if (dotted_exchange(exchange)) return Result<void>::err(OB_ERR_INVALID_ARG, kDottedExchange);
    std::string key = build_symbol_key(symbol, exchange);

    // Check if the shard has mm_nodes — use round-robin routing
    {
        std::lock_guard<std::mutex> lock(mtx_);
        std::string shard_id;
        auto it = shard_map_.assignments.find(key);
        if (it != shard_map_.assignments.end()) {
            shard_id = it->second;
        } else {
            shard_id = hash_ring_.lookup(key);
        }

        auto shard_it = shard_map_.shards.find(shard_id);
        if (shard_it != shard_map_.shards.end() && !shard_it->second.mm_nodes.empty()) {
            OrderbookClient* mm_client = get_client_mm(shard_id);
            if (mm_client) {
                return write(*mm_client);
            }
            // Fall through to normal routing if mm_client unavailable
        }
    }

    return execute_with_migration_retry(key, write);
}

// ── 11.4  flush() ────────────────────────────────────────────────────────────

Result<void> ShardRouter::flush() {
    std::lock_guard<std::mutex> lock(mtx_);

    OB_LOG_DEBUG("shard_router", "Broadcasting FLUSH to %zu shards", clients_.size());

    for (auto& [shard_id, client] : clients_) {
        if (!client || !client->connected()) continue;
        auto res = client->flush();
        if (!res) {
            OB_LOG_WARN("shard_router", "FLUSH failed on shard=%s: %s",
                        shard_id.c_str(), res.error_message().c_str());
            return res;
        }
    }
    return Result<void>::ok();
}

// ── 11.5  extract_symbols_from_sql() ─────────────────────────────────────────

std::optional<std::vector<std::string>> ShardRouter::extract_symbols_from_sql(
    std::string_view sql) const {
    std::vector<std::string> symbols;

    // Parse FROM clause: FROM 'SYMBOL'.'EXCHANGE' or FROM SYMBOL.EXCHANGE
    // A dot inside the quoted symbol belongs to the symbol (#169).
    std::string sql_str(sql);

    // Simple regex-free parser for FROM clause
    // Look for "FROM" (case-insensitive)
    std::string upper_sql = sql_str;
    std::transform(upper_sql.begin(), upper_sql.end(), upper_sql.begin(), ::toupper);

    auto from_pos = upper_sql.find("FROM ");
    if (from_pos == std::string::npos) {
        from_pos = upper_sql.find("FROM\t");
    }
    if (from_pos == std::string::npos) return symbols;

    size_t pos = from_pos + 5;  // skip "FROM "

    // Skip whitespace
    while (pos < sql_str.size() && (sql_str[pos] == ' ' || sql_str[pos] == '\t'))
        ++pos;

    // Parse symbol: optionally quoted with single quotes
    std::string symbol;
    bool quoted = false;
    if (pos < sql_str.size() && sql_str[pos] == '\'') {
        quoted = true;
        ++pos;
    }
    while (pos < sql_str.size() && sql_str[pos] != '\'' &&
           (quoted || (sql_str[pos] != '.' && sql_str[pos] != ' ' && sql_str[pos] != '\t'))) {
        symbol += sql_str[pos++];
    }
    if (quoted && pos < sql_str.size() && sql_str[pos] == '\'') ++pos;

    while (pos < sql_str.size() && (sql_str[pos] == ' ' || sql_str[pos] == '\t'))
        ++pos;
    // Skip dot
    if (pos < sql_str.size() && sql_str[pos] == '.') ++pos;

    // Skip whitespace
    while (pos < sql_str.size() && (sql_str[pos] == ' ' || sql_str[pos] == '\t'))
        ++pos;

    // Parse exchange: optionally quoted
    std::string exchange;
    quoted = false;
    if (pos < sql_str.size() && sql_str[pos] == '\'') {
        quoted = true;
        ++pos;
    }
    while (pos < sql_str.size() && sql_str[pos] != '\'' &&
           (quoted || (sql_str[pos] != ' ' && sql_str[pos] != '\t' &&
                       sql_str[pos] != '\n' && sql_str[pos] != ';'))) {
        exchange += sql_str[pos++];
    }

    if (dotted_exchange(exchange)) return std::nullopt;
    if (!symbol.empty() && !exchange.empty()) {
        symbols.push_back(symbol + "." + exchange);
    }

    return symbols;
}

// ── 11.5  query() ────────────────────────────────────────────────────────────

Result<QueryResult> ShardRouter::query(std::string_view sql) {
    const auto parsed = extract_symbols_from_sql(sql);
    if (!parsed) return Result<QueryResult>::err(OB_ERR_INVALID_ARG, kDottedExchange);
    const auto& symbols = *parsed;

    if (symbols.empty()) {
        // Can't determine symbol — send to first available shard
        std::lock_guard<std::mutex> lock(mtx_);
        for (auto& [shard_id, client] : clients_) {
            if (client && client->connected()) {
                return client->query(sql);
            }
        }
        return Result<QueryResult>::err(OB_ERR_IO, "no shards available");
    }

    if (symbols.size() == 1) {
        // Single-symbol query — route to owning shard
        return execute_with_migration_retry(symbols[0],
            [&](OrderbookClient& c) {
                return c.query(sql);
            });
    }

    // Multi-symbol fan-out: group symbols by shard, query each shard once
    std::unordered_map<std::string, std::vector<std::string>> shard_symbols;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        for (const auto& sym_key : symbols) {
            auto it = shard_map_.assignments.find(sym_key);
            std::string sid = (it != shard_map_.assignments.end())
                                  ? it->second
                                  : hash_ring_.lookup(sym_key);
            shard_symbols[sid].push_back(sym_key);
        }
    }

    OB_LOG_DEBUG("shard_router", "Query fan-out to %zu shards for %zu symbols",
                 shard_symbols.size(), symbols.size());

    // Execute on each shard and merge results
    QueryResult merged;
    for (auto& [shard_id, syms] : shard_symbols) {
        OrderbookClient* client = nullptr;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            client = get_client(shard_id);
        }
        if (!client) {
            OB_LOG_ERROR("shard_router", "Shard unreachable for fan-out: shard=%s",
                         shard_id.c_str());
            return Result<QueryResult>::err(OB_ERR_IO,
                "shard " + shard_id + " unreachable");
        }

        auto res = client->query(sql);
        if (!res) return res;

        auto& rows = res.value().rows;
        merged.rows.insert(merged.rows.end(), rows.begin(), rows.end());
    }

    // Sort merged results by timestamp
    std::sort(merged.rows.begin(), merged.rows.end(),
              [](const QueryRow& a, const QueryRow& b) {
                  return a.timestamp_ns < b.timestamp_ns;
              });

    return Result<QueryResult>::ok(std::move(merged));
}

// ── 11.4  ping() ─────────────────────────────────────────────────────────────

Result<bool> ShardRouter::ping() {
    std::lock_guard<std::mutex> lock(mtx_);
    for (auto& [shard_id, client] : clients_) {
        if (client && client->connected()) {
            OB_LOG_DEBUG("shard_router", "Ping routed to shard=%s", shard_id.c_str());
            return client->ping();
        }
    }
    OB_LOG_WARN("shard_router", "Ping failed: no shards available");
    return Result<bool>::err(OB_ERR_IO, "no shards available");
}

} // namespace ob
