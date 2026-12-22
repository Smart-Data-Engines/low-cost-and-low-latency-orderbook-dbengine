#include "orderbook/command_parser.hpp"

#include "orderbook/auth.hpp"
#include "orderbook/data_model.hpp"
#include "exchange_name.hpp"
#include "orderbook/logger.hpp"

#include <algorithm>
#include <charconv>
#include <cctype>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace ob {

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Trim trailing whitespace and newlines from a string_view.
static std::string_view rtrim(std::string_view sv) {
    while (!sv.empty() && (sv.back() == '\n' || sv.back() == '\r' ||
                           sv.back() == ' '  || sv.back() == '\t')) {
        sv.remove_suffix(1);
    }
    return sv;
}

/// Extract whitespace-delimited tokens from a string_view.
/// Split on runs of spaces and tabs into `out`, which is cleared first and keeps its capacity.
///
/// The out-parameter exists for one call site: `parse_minsert()` tokenizes **every level line**, so
/// a 20-level update allocated twenty-one vectors where one would do. Measured before this, under
/// a pipelining client, allocation was **21.0%** of the server's CPU against 15.5% for the book
/// update itself. The tokens are already `string_view`s into the caller's buffer, so nothing here
/// copies text; what cost was the vector.
static void tokenize_into(std::string_view sv, std::vector<std::string_view>& out) {
    out.clear();
    size_t i = 0;
    while (i < sv.size()) {
        // skip whitespace
        while (i < sv.size() && (sv[i] == ' ' || sv[i] == '\t')) ++i;
        if (i >= sv.size()) break;
        size_t start = i;
        while (i < sv.size() && sv[i] != ' ' && sv[i] != '\t') ++i;
        out.push_back(sv.substr(start, i - start));
    }
}

/// The allocating form, kept for the two call sites that tokenize once per command.
static std::vector<std::string_view> tokenize(std::string_view sv) {
    std::vector<std::string_view> tokens;
    tokenize_into(sv, tokens);
    return tokens;
}

/// Case-insensitive comparison of a string_view against a literal.
/// ASCII-only, and deliberately so: `std::toupper` consults the current locale, which showed up at
/// **2.21% of the server's CPU** in a profile of the ingest path — for comparing command names
/// against literals. Every name this protocol has is ASCII (`INSERT`, `MINSERT`, `SELECT`, …), and
/// a locale that mapped one of those letters differently would change what command a client had
/// sent, so locale-awareness here is a hazard rather than a feature.
static constexpr char ascii_upper(char c) {
    return (c >= 'a' && c <= 'z') ? static_cast<char>(c - ('a' - 'A')) : c;
}

static bool iequals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        if (ascii_upper(a[i]) != ascii_upper(b[i])) return false;
    }
    return true;
}

// ── Command grammar ───────────────────────────────────────────────────────────

/// The most tokens a command line may carry, keyword included, and what it accepts instead.
///
/// Indexed by `CommandType`, so a new enumerator **does not compile** until a row exists - the same
/// mechanism as the missing `default:` in `allowed_before_authentication()`, and for the same
/// reason. #107 was not one defect in the two commands the roadmap named: every branch read the
/// fields it knew and ignored the rest. Measured before this table existed, against master:
/// **fourteen command shapes accepted a token nobody reads**, and five of them stored a row for it
/// (`INSERT AAA EX bid 100 5 1 notanumber` -> `OK`, one row). Fixing two would have left twelve and
/// handed the silence to command nineteen.
///
/// `AUTH` is the one branch that already refused a trailing token, through an exact
/// `tokens.size() != 3` written by whoever happened to think of it there. That is the argument for
/// a table rather than eighteen habits: correct behaviour present in one place out of eighteen is
/// indistinguishable from nobody having decided.
///
/// Only the **maximum** lives here. Each branch keeps its own minimum, because a branch that reads
/// `tokens[5]` needs the guard that makes the read safe - and a minimum in this table would be read
/// by nothing, which is a poor field to add in the same repository that spent an item on the fifth
/// one (#104).
static constexpr CommandGrammar kGrammar[] = {
    {CommandType::SELECT,       "SELECT",       std::nullopt,
     "SELECT <query>", true},
    {CommandType::INSERT,       "INSERT",       8,
     "INSERT <symbol> <exchange> <bid|ask> <price> <qty> [count] [event_time_ns]", true},
    {CommandType::MINSERT,      "MINSERT",      6,
     "MINSERT <symbol> <exchange> <bid|ask> <n_levels> [event_time_ns], then one "
     "<price> <qty> [count] line per level", true},
    {CommandType::FLUSH,        "FLUSH",        1, "FLUSH", true},
    {CommandType::PING,         "PING",         1, "PING", true},
    {CommandType::STATUS,       "STATUS",       1, "STATUS", true},
    {CommandType::ROLE,         "ROLE",         1, "ROLE", true},
    {CommandType::FAILOVER,     "FAILOVER",     2, "FAILOVER <target_node_id>", true},
    {CommandType::QUIT,         "QUIT",         1, "QUIT", true},
    {CommandType::COMPRESS,     "COMPRESS",     2, "COMPRESS LZ4", true},
    {CommandType::SHARD_MAP,    "SHARD_MAP",    1, "SHARD_MAP", true},
    {CommandType::SHARD_INFO,   "SHARD_INFO",   1, "SHARD_INFO", true},
    {CommandType::MIGRATE,      "MIGRATE",      3, "MIGRATE <symbol.exchange> <target_shard_id>",
     true},
    {CommandType::ADOPT,        "ADOPT",        4,
     "ADOPT <symbol.exchange> BEGIN <source_shard_id>, or ADOPT <symbol.exchange> END|ABANDON", true},
    {CommandType::MM_PEERS,     "MM_PEERS",     1, "MM_PEERS", true},
    {CommandType::MM_CONFLICTS, "MM_CONFLICTS", 2, "MM_CONFLICTS [limit]", true},
    {CommandType::SUBSCRIBE,    "SUBSCRIBE",    std::nullopt, "SUBSCRIBE <query>", true},
    {CommandType::UNSUBSCRIBE,  "UNSUBSCRIBE",  2,
     "UNSUBSCRIBE [id], where no id means every subscription of this session", true},
    {CommandType::AUTH,         "AUTH",         3,
     "AUTH to ask for a challenge, or AUTH <identity> <response> to answer one", false},
    {CommandType::BOOK,         "BOOK",         4,
     "BOOK <symbol> <exchange> [depth]", true},
    {CommandType::BACKUP,       "BACKUP",       2, "BACKUP, or BACKUP STATUS", true},
    {CommandType::RINGS,        "RINGS",        2, "RINGS [bytes]", true},
    {CommandType::MREPLACE,     "MREPLACE",     6,
     "MREPLACE <symbol> <exchange> <bid|ask> <n_levels> [event_time_ns], then one "
     "<price> <qty> [count] line per level; the side becomes exactly these levels, and 0 levels "
     "empties it", true},
};

static_assert(std::size(kGrammar) == static_cast<size_t>(CommandType::UNKNOWN),
              "every CommandType except UNKNOWN declares its arity - add a row above (#107)");

// The rows *are* the enum, so the assert above is about coverage rather than about count. Written
// as an immediately-invoked constexpr lambda rather than a named helper, because a named function
// used only by a `static_assert` has no run-time caller and CodeQL's `cpp/unused-static-function`
// says so - correctly, from where it is standing. The check belongs in the assertion anyway; this
// way there is nothing to mistake for dead code.
static_assert([] {
    for (size_t i = 0; i < std::size(kGrammar); ++i) {
        if (static_cast<size_t>(kGrammar[i].type) != i) return false;
    }
    return true;
}(), "kGrammar rows must be in CommandType order");

/// `<price> <qty> [count]` - the grammar of one line of a MINSERT payload.
static constexpr size_t kMinsertLevelTokens = 3;

// An empty `max_tokens` is an exemption from counting here, not an exemption from refusing: both free-form
// commands hand the whole line to the query parser, and that parser refuses a trailing token by
// name (measured: `SELECT * FROM 'AAA'.'EX' garbage` ->
// `ERR Parse error at line 1, col 26: unexpected token 'garbage'`). The message built below borrows
// its words deliberately - one protocol that says "unexpected token" two ways is one protocol to
// learn twice.

std::span<const CommandGrammar> command_grammar() { return {kGrammar, std::size(kGrammar)}; }

/// The row for a type, for the callers that already know which command they are parsing.
static const CommandGrammar& grammar_of(CommandType type) {
    return kGrammar[static_cast<size_t>(type)];
}

static const CommandGrammar* grammar_for_keyword(std::string_view keyword) {
    for (const auto& g : kGrammar) {
        if (iequals(keyword, g.keyword)) return &g;
    }
    return nullptr;
}

/// Refuse a line, recording what the sender will read.
///
/// DEBUG rather than WARN, and that is a division of labour rather than a downgrade: this function
/// knows *what* is wrong and nothing about *who* sent it, because the parser is pure and has no fd.
/// The WARN with the fd is in `execute_command`, where both halves are available, so an operator
/// reads one line instead of correlating two.
static Command& refuse(Command& cmd, std::string why) {
    OB_LOG_DEBUG("cmd_parser", "Refusing a command line: %s", why.c_str());
    cmd.type  = CommandType::UNKNOWN;
    cmd.error = std::move(why);
    return cmd;
}

/// The token first, because that is the word the sender has to look at; the grammar second, because
/// that is what they can do about it.
static std::string extra_token_message(const CommandGrammar& g, std::string_view token) {
    std::string msg = "unexpected token ";
    if (g.may_quote_token) {
        msg += '\'';
        msg.append(token);
        msg += '\'';
    }
    msg += "; ";
    msg.append(g.keyword);
    msg += " takes: ";
    msg.append(g.usage);
    return msg;
}

/// Read the optional event-time field, or say why it is not one (#105).
///
/// Returns false having filled `cmd` with the refusal. Shared by `INSERT` and `MINSERT` because one
/// field spelled two ways is one field that drifts - the engine has paid for that in
/// `ob_mm_peers_connected` (counted in three places, none of them `accept()`) and in the four copies
/// of "which shapes are writes".
static bool read_event_time(Command& cmd, std::string_view token, std::string_view what,
                            std::optional<uint64_t>& out) {
    uint64_t value = 0;
    auto [ptr, ec] = std::from_chars(token.data(), token.data() + token.size(), value);
    if (ec != std::errc{} || ptr != token.data() + token.size()) {
        refuse(cmd, "invalid event time '" + std::string(token) + "'; " + std::string(what) +
                        " takes nanoseconds since the epoch");
        return false;
    }
    if (value == 0) {
        // Zero is how "unassigned" is spelled everywhere else here - `DeltaUpdate::sequence_number`
        // uses it for exactly that - so accepting it would make "I have no time for this row" and
        // "stamp it on arrival" the same request, in the one place where telling them apart is the
        // feature.
        refuse(cmd, "event time 0 means \"unassigned\"; omit the field to get arrival time");
        return false;
    }
    out = value;
    return true;
}

// ── What a known command could not read (#222) ───────────────────────────────
//
// A known command with an argument the parser could not read used to come back `unknown command`,
// about a command the server has - #107's silence in its other shape. Found when a client sent a
// decimal price, `INSERT FRESH TEST bid 100.5 3`: prices are integers in the instrument's smallest
// sub-unit, and nothing said so. Each refusal names what it could not read - the field and the
// token, or what is missing - and says what the command takes. The messages are built only when
// refusing, so a command that parses costs no string. AUTH is the exception, by its own design: a
// line that is not its shape is not the protocol, and it says nothing to whoever sent it.

static constexpr std::string_view kLevelLineUsage = "<price> <qty> [count]";
static constexpr std::string_view kPriceUnit = " - prices are integers in the smallest sub-unit";

/// Refuse a command with `what`, followed by what the command takes.
static Command& refuse_with_usage(Command& cmd, CommandType of, std::string what) {
    const CommandGrammar& g = grammar_of(of);
    what += "; ";
    what.append(g.keyword);
    what += " takes: ";
    what.append(g.usage);
    return refuse(cmd, std::move(what));
}

/// "a 64-bit integer", "a non-negative 32-bit integer": what the field's type holds, which is what
/// the token had to be - out of range included. Derived from the type, so a field that changes width
/// changes its refusal with it.
template <typename T>
static std::string integer_kind() {
    return std::string(std::is_signed_v<T> ? "a " : "a non-negative ") +
           std::to_string(sizeof(T) * 8) + "-bit integer";
}

/// Read one integer field of an INSERT or of a MINSERT level line (`level_line`, from 1), or refuse
/// naming it. `hint` follows the token: what a price is, for a price.
template <typename T>
static bool read_write_field(Command& cmd, std::string_view token, T& out, CommandType of,
                             std::string_view field, size_t level_line = 0,
                             std::string_view hint = {}) {
    auto [ptr, ec] = std::from_chars(token.data(), token.data() + token.size(), out);
    if (ec == std::errc{} && ptr == token.data() + token.size()) return true;

    std::string what;
    if (level_line == 0) {
        what.append(grammar_of(of).keyword);
        what += ' ';
        what.append(field);
    } else {
        what.append(field);
        what += " on level line ";
        what += std::to_string(level_line);
    }
    what += " is not ";
    what += integer_kind<T>();
    what += ": '";
    what.append(token);
    what += '\'';
    what.append(hint);
    if (level_line == 0) {
        refuse_with_usage(cmd, of, std::move(what));
    } else {
        what += "; a level line takes: ";
        what.append(kLevelLineUsage);
        refuse(cmd, std::move(what));
    }
    return false;
}

/// `bid` or `ask`, in either case, or refuse naming the token.
static bool read_side(Command& cmd, std::string_view token, uint8_t& out, CommandType of) {
    if (iequals(token, "bid")) { out = 0; return true; }
    if (iequals(token, "ask")) { out = 1; return true; }
    refuse_with_usage(cmd, of, std::string(grammar_of(of).keyword) + " side is neither bid nor ask: '" +
                              std::string(token) + "'");
    return false;
}

// ── parse_command ──────────────────────────────────────────────────────────────

Command parse_command(std::string_view line) {
    Command cmd{};
    cmd.type = CommandType::UNKNOWN;

    std::string_view trimmed = rtrim(line);
    if (trimmed.empty()) return cmd;

    auto tokens = tokenize(trimmed);
    if (tokens.empty()) return cmd;

    std::string_view first = tokens[0];

    // Arity before dispatch, so every branch below inherits the refusal instead of each one having
    // to remember it. An unrecognised keyword has no row and falls through to UNKNOWN, where the
    // honest answer is still `unknown command` (#107).
    if (const CommandGrammar* g = grammar_for_keyword(first)) {
        if (g->max_tokens && tokens.size() > *g->max_tokens) {
            return refuse(cmd, extra_token_message(*g, tokens[*g->max_tokens]));
        }
    }

    if (iequals(first, "SELECT")) {
        cmd.type = CommandType::SELECT;
        // Store the entire trimmed line (including "SELECT") as raw_sql
        cmd.raw_sql = std::string(trimmed);
        return cmd;
    }

    if (iequals(first, "INSERT")) {
        // Need at least 6 tokens: INSERT symbol exchange side price qty
        if (tokens.size() < 6) {
            return refuse_with_usage(cmd, CommandType::INSERT,
                                "INSERT needs a symbol, an exchange, a side, a price and a quantity");
        }

        InsertArgs args;
        args.symbol   = std::string(tokens[1]);
        if (dotted_exchange(tokens[2])) return refuse(cmd, kDottedExchange);
        args.exchange = std::string(tokens[2]);

        if (!read_side(cmd, tokens[3], args.side, CommandType::INSERT)) return cmd;
        if (!read_write_field(cmd, tokens[4], args.price, CommandType::INSERT, "price", 0,
                              kPriceUnit)) {
            return cmd;
        }
        if (!read_write_field(cmd, tokens[5], args.qty, CommandType::INSERT, "quantity")) {
            return cmd;
        }

        // optional count (default 1)
        args.count = 1;
        if (tokens.size() >= 7 &&
            !read_write_field(cmd, tokens[6], args.count, CommandType::INSERT, "count")) {
            return cmd;
        }

        // optional event time (#105). Last and optional is the only shape in which an old client
        // and a new server understand each other without negotiating: six fields still mean exactly
        // what they meant.
        if (tokens.size() >= 8 && !read_event_time(cmd, tokens[7], "INSERT", args.timestamp_ns)) {
            return cmd;
        }

        cmd.type = CommandType::INSERT;
        cmd.insert_args = std::move(args);
        return cmd;
    }

    // A block keyword on a line of its own: a `MREPLACE` of no levels, which is one line because
    // there is nothing to frame (#233), or a block whose level lines never came. One parser for
    // both shapes, so the line is answered as the command it names rather than as `unknown`.
    if (iequals(first, "MINSERT") || iequals(first, "MREPLACE")) return parse_minsert(trimmed);

    if (iequals(first, "FLUSH"))  { cmd.type = CommandType::FLUSH;  return cmd; }
    if (iequals(first, "PING"))   { cmd.type = CommandType::PING;   return cmd; }
    if (iequals(first, "STATUS")) { cmd.type = CommandType::STATUS; return cmd; }
    if (iequals(first, "ROLE"))   { cmd.type = CommandType::ROLE;   return cmd; }
    if (iequals(first, "QUIT"))   { cmd.type = CommandType::QUIT;   return cmd; }

    if (iequals(first, "FAILOVER")) {
        if (tokens.size() < 2) {
            return refuse_with_usage(cmd, CommandType::FAILOVER,
                                     "FAILOVER needs the node to hand the role to");
        }
        cmd.type = CommandType::FAILOVER;
        cmd.target_node_id = std::string(tokens[1]);
        return cmd;
    }

    if (iequals(first, "AUTH")) {
        // `AUTH` alone asks for a challenge; `AUTH <identity> <response>` answers one.
        if (tokens.size() == 1) {
            cmd.type = CommandType::AUTH;
            OB_LOG_DEBUG("cmd_parser", "Parsed command: AUTH (challenge request)");
            return cmd;
        }
        if (tokens.size() != 3) return cmd; // UNKNOWN
        std::string identity(tokens[1]);
        std::string response(tokens[2]);
        // Shape is checked here so that nothing malformed reaches a constant-time comparison, and
        // so that the identity a log line quotes is already within a known charset. A bad shape is
        // UNKNOWN rather than AUTH: it is not a failed authentication attempt, it is not the
        // protocol.
        if (identity.empty() || identity.size() > kMaxIdentityChars) return cmd;
        if (!is_auth_hex(response)) return cmd;
        cmd.type          = CommandType::AUTH;
        cmd.auth_identity = std::move(identity);
        cmd.auth_response = std::move(response);
        OB_LOG_DEBUG("cmd_parser", "Parsed command: AUTH response for identity=%s",
                     cmd.auth_identity.c_str());
        return cmd;
    }

    if (iequals(first, "COMPRESS")) {
        if (tokens.size() >= 2 && iequals(tokens[1], "LZ4")) {
            cmd.type = CommandType::COMPRESS;
            return cmd;
        }
        if (tokens.size() < 2) {
            return refuse_with_usage(cmd, CommandType::COMPRESS, "COMPRESS needs a codec");
        }
        return refuse_with_usage(cmd, CommandType::COMPRESS,
                                 "COMPRESS knows one codec, LZ4, and not '" +
                                     std::string(tokens[1]) + "'");
    }

    if (iequals(first, "SHARD_MAP")) {
        cmd.type = CommandType::SHARD_MAP;
        OB_LOG_DEBUG("cmd_parser", "Parsed command: SHARD_MAP");
        return cmd;
    }

    if (iequals(first, "SHARD_INFO")) {
        cmd.type = CommandType::SHARD_INFO;
        OB_LOG_DEBUG("cmd_parser", "Parsed command: SHARD_INFO");
        return cmd;
    }

    if (iequals(first, "MIGRATE")) {
        // MIGRATE <symbol_key> <target_shard_id>
        if (tokens.size() < 3) {
            return refuse_with_usage(cmd, CommandType::MIGRATE,
                                     "MIGRATE needs a symbol and the shard to move it to");
        }
        cmd.type = CommandType::MIGRATE;
        cmd.migrate_symbol = std::string(tokens[1]);
        cmd.migrate_target_shard = std::string(tokens[2]);
        OB_LOG_DEBUG("cmd_parser", "Parsed command: MIGRATE symbol=%s target=%s",
                     cmd.migrate_symbol.c_str(), cmd.migrate_target_shard.c_str());
        return cmd;
    }

    if (iequals(first, "ADOPT")) {
        // ADOPT <symbol_key> BEGIN <source_shard_id> | END | ABANDON - the target's half of a
        // migration (#196), sent by the shard the symbol moves from.
        if (tokens.size() < 3) {
            return refuse_with_usage(cmd, CommandType::ADOPT,
                                     "ADOPT needs a symbol and BEGIN, END or ABANDON");
        }
        std::string action(tokens[2]);
        for (char& c : action) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        if (action != "BEGIN" && action != "END" && action != "ABANDON") {
            return refuse_with_usage(cmd, CommandType::ADOPT,
                                     "ADOPT action is not BEGIN, END or ABANDON: '" +
                                         std::string(tokens[2]) + "'");
        }
        if (action == "BEGIN" && tokens.size() < 4) {   // BEGIN names the source
            return refuse_with_usage(cmd, CommandType::ADOPT,
                                     "ADOPT BEGIN needs the shard the symbol comes from");
        }
        cmd.type = CommandType::ADOPT;
        cmd.migrate_symbol = std::string(tokens[1]);
        cmd.adopt_action = action;
        if (action == "BEGIN") cmd.adopt_source_shard = std::string(tokens[3]);
        OB_LOG_DEBUG("cmd_parser", "Parsed command: ADOPT symbol=%s action=%s source=%s",
                     cmd.migrate_symbol.c_str(), cmd.adopt_action.c_str(),
                     cmd.adopt_source_shard.c_str());
        return cmd;
    }

    if (iequals(first, "BACKUP")) {
        // BACKUP | BACKUP STATUS (#34). No path: the server writes where its --backup-dir says.
        if (tokens.size() >= 2 && !iequals(tokens[1], "STATUS")) {
            return refuse_with_usage(cmd, CommandType::BACKUP,
                                     "BACKUP's one argument is STATUS, not '" +
                                         std::string(tokens[1]) + "'");
        }
        cmd.type = CommandType::BACKUP;
        cmd.backup_status = tokens.size() >= 2;
        OB_LOG_DEBUG("cmd_parser", "Parsed command: BACKUP%s", cmd.backup_status ? " STATUS" : "");
        return cmd;
    }

    if (iequals(first, "MM_PEERS")) {
        cmd.type = CommandType::MM_PEERS;
        OB_LOG_DEBUG("cmd_parser", "Parsed command: MM_PEERS");
        return cmd;
    }

    if (iequals(first, "RINGS")) {
        // RINGS [bytes] (#52, step 2): move this session to rings in shared memory. Whether the
        // size is one the server takes is the server's to say; here only that it is a number.
        cmd.type = CommandType::RINGS;
        if (tokens.size() >= 2) {
            uint64_t bytes = 0;
            const auto sv = tokens[1];
            const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), bytes);
            if (ec != std::errc{} || ptr != sv.data() + sv.size() || bytes == 0) {
                return refuse(cmd, "RINGS size is not a number of bytes: '" + std::string(sv) +
                                       "'; RINGS takes: RINGS [bytes]");
            }
            cmd.ring_bytes = bytes;
        }
        OB_LOG_DEBUG("cmd_parser", "Parsed command: RINGS bytes=%llu",
                     static_cast<unsigned long long>(cmd.ring_bytes));
        return cmd;
    }

    if (iequals(first, "MM_CONFLICTS")) {
        cmd.type = CommandType::MM_CONFLICTS;
        if (tokens.size() >= 2) {
            size_t limit_val = 0;
            auto sv = tokens[1];
            auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), limit_val);
            if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
                // Was: keep the default of 100. That is the trailing-token silence in its other
                // shape - a token the sender meant to matter, replaced by a number they did not
                // ask for - and `UNSUBSCRIBE` three cases below already refuses exactly this,
                // having learnt it from #36. Answering 100 conflicts to `MM_CONFLICTS notanumber`
                // is an answer to a question nobody asked (#107).
                return refuse(cmd, "MM_CONFLICTS limit is not a number: '" + std::string(sv) +
                                       "'; MM_CONFLICTS takes: MM_CONFLICTS [limit]");
            }
            cmd.mm_conflicts_limit = limit_val;
        }
        OB_LOG_DEBUG("cmd_parser", "Parsed command: MM_CONFLICTS limit=%zu", cmd.mm_conflicts_limit);
        return cmd;
    }

    if (iequals(first, "BOOK")) {
        // Two bare tokens rather than the query language's `'SYM'.'EXCH'`, and the spec's first
        // sketch had it the other way round. The quoted form belongs to the commands this layer
        // hands to the SQL parser; `BOOK` is tokenised here, like `INSERT` and `MINSERT`, which
        // are the other per-symbol tokenised commands. A quote parser for one command would be a
        // second syntax for one idea.
        static constexpr const char* kBookUsage = "BOOK <symbol> <exchange> [depth]";
        if (tokens.size() < 3) {
            return refuse(cmd, std::string("BOOK needs a symbol and an exchange; BOOK takes: ") +
                                   kBookUsage);
        }
        cmd.type = CommandType::BOOK;
        cmd.book_args.symbol   = std::string(tokens[1]);
        if (dotted_exchange(tokens[2])) return refuse(cmd, kDottedExchange);
        cmd.book_args.exchange = std::string(tokens[2]);

        if (tokens.size() >= 4) {
            uint32_t depth_val = 0;
            auto sv = tokens[3];
            auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), depth_val);
            if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
                return refuse(cmd, "BOOK depth is not a number: '" + std::string(sv) +
                                       "'; BOOK takes: " + kBookUsage);
            }
            if (depth_val == 0) {
                // Refused rather than read as "no depth given": an empty answer on request is
                // indistinguishable from a book that is not there, and those are different
                // answers. Omit the argument to ask for everything.
                return refuse(cmd, std::string("BOOK depth must be at least 1; omit it to ask for "
                                               "every level. BOOK takes: ") + kBookUsage);
            }
            if (depth_val > MAX_LEVELS) {
                // Named, not clamped. A client asking for five thousand levels is asking for
                // something this engine cannot store, and silence makes that its own reading
                // error (#107).
                return refuse(cmd, "BOOK depth '" + std::string(sv) + "' exceeds the maximum " +
                                       std::to_string(MAX_LEVELS) + " levels per side; BOOK "
                                       "takes: " + kBookUsage);
            }
            cmd.book_args.depth = depth_val;
        }
        OB_LOG_DEBUG("cmd_parser", "Parsed command: BOOK symbol=%s exchange=%s depth=%u",
                     cmd.book_args.symbol.c_str(), cmd.book_args.exchange.c_str(),
                     cmd.book_args.depth);
        return cmd;
    }

    if (iequals(first, "SUBSCRIBE")) {
        cmd.type = CommandType::SUBSCRIBE;
        // The whole line, including the keyword: the query engine parses it, not this layer.
        cmd.subscribe_sql = std::string(trimmed);
        OB_LOG_DEBUG("cmd_parser", "Parsed command: SUBSCRIBE %s", cmd.subscribe_sql.c_str());
        return cmd;
    }

    if (iequals(first, "UNSUBSCRIBE")) {
        cmd.type = CommandType::UNSUBSCRIBE;
        if (tokens.size() >= 2) {
            uint64_t id_val = 0;
            auto sv = tokens[1];
            auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), id_val);
            if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
                // A malformed id is refused rather than read as "cancel everything". Silently
                // widening a typo into "all of them" is the shape of the argument-parser defect in
                // #36: a flag that did not parse started the server anyway. Refused like every other
                // line rather than with a WARN of its own: a refusal is reachable before
                // authentication, so the server says it once a connection and counts the rest.
                return refuse_with_usage(cmd, CommandType::UNSUBSCRIBE,
                                         "UNSUBSCRIBE id is not a number: '" + std::string(sv) +
                                             "'");
            }
            cmd.unsubscribe_id = id_val;
        }
        OB_LOG_DEBUG("cmd_parser", "Parsed command: UNSUBSCRIBE id=%llu",
                     static_cast<unsigned long long>(cmd.unsubscribe_id));
        return cmd;
    }

    return cmd; // UNKNOWN
}

// ── parse_minsert ─────────────────────────────────────────────────────────────

/// Split a string_view into lines on '\n'.
static std::vector<std::string_view> split_lines(std::string_view sv) {
    std::vector<std::string_view> lines;
    // Reserved from the newline count rather than grown from empty. A `MINSERT` block is one
    // header line plus one line per level, and `MAX_LEVELS` is 1000 — so growing from zero costs
    // about eleven reallocations and copies of up to 16 KB, against one extra sequential pass over
    // a block that is already in cache.
    lines.reserve(static_cast<size_t>(std::count(sv.begin(), sv.end(), '\n')) + 1);
    size_t pos = 0;
    while (pos < sv.size()) {
        size_t nl = sv.find('\n', pos);
        if (nl == std::string_view::npos) {
            auto tail = rtrim(sv.substr(pos));
            if (!tail.empty()) lines.push_back(tail);
            break;
        }
        auto segment = rtrim(sv.substr(pos, nl - pos));
        if (!segment.empty()) lines.push_back(segment);
        pos = nl + 1;
    }
    return lines;
}

Command parse_minsert(std::string_view block) {
    Command cmd{};
    cmd.type = CommandType::UNKNOWN;

    auto lines = split_lines(block);
    if (lines.empty()) return cmd;

    // ── Parse header ──────────────────────────────────────────────────────
    // The keyword before the length: a block of something else is unknown, not a short MINSERT.
    // `MREPLACE` is the same block with another meaning (#233) - the side becomes exactly its
    // levels - so it is read here, field for field, and may carry no levels at all.
    auto header_tokens = tokenize(lines[0]);
    if (header_tokens.empty()) return cmd;
    CommandType kind = CommandType::UNKNOWN;
    if (iequals(header_tokens[0], "MINSERT")) {
        kind = CommandType::MINSERT;
    } else if (iequals(header_tokens[0], "MREPLACE")) {
        kind = CommandType::MREPLACE;
    } else {
        return cmd;
    }
    const CommandGrammar& g = grammar_of(kind);
    if (header_tokens.size() < 5) {
        return refuse_with_usage(cmd, kind,
                                 std::string(g.keyword) +
                                     " needs a symbol, an exchange, a side and a number of levels");
    }

    // The header's arity comes from the same table as every single-line command, because the field
    // #105 will add is a header field - and a batch that carried it to a server too old to know it
    // would otherwise be accepted with the time discarded, which is the defect #105 is about, one
    // layer out (#107).
    if (g.max_tokens && header_tokens.size() > *g.max_tokens) {
        return refuse(cmd, extra_token_message(g, header_tokens[*g.max_tokens]));
    }

    MinsertArgs args{};
    args.symbol   = std::string(header_tokens[1]);
    if (dotted_exchange(header_tokens[2])) return refuse(cmd, kDottedExchange);
    args.exchange = std::string(header_tokens[2]);

    if (!read_side(cmd, header_tokens[3], args.side, kind)) return cmd;

    // n_levels: at least one for a MINSERT, which without levels changes nothing; none allowed for
    // a MREPLACE, which then empties the side. Refused by name rather than as `unknown command`,
    // which is what a count of 0 or 1001 used to be answered with - #222's silence, one field it
    // had not reached.
    {
        const uint16_t least = kind == CommandType::MREPLACE ? 0 : 1;
        uint16_t nl_val = 0;
        auto sv = header_tokens[4];
        auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), nl_val);
        if (ec != std::errc{} || ptr != sv.data() + sv.size() || nl_val < least ||
            nl_val > MAX_LEVELS) {
            return refuse_with_usage(cmd, kind,
                                     std::string(g.keyword) + " number of levels is not " +
                                         std::to_string(least) + " to " +
                                         std::to_string(MAX_LEVELS) + ": '" + std::string(sv) +
                                         "'");
        }
        args.n_levels = nl_val;
    }

    // optional event time for the whole batch (#105)
    if (header_tokens.size() >= 6 &&
        !read_event_time(cmd, header_tokens[5], g.keyword, args.timestamp_ns)) {
        return cmd;
    }

    // ── Parse payload lines ───────────────────────────────────────────────
    if (lines.size() < static_cast<size_t>(1 + args.n_levels)) {
        return refuse(cmd, std::string(g.keyword) + " announced " +
                               std::to_string(args.n_levels) + " level line(s) and carried " +
                               std::to_string(lines.size() - 1));
    }

    args.levels.reserve(args.n_levels);
    // One buffer for every level line, not one per line — see tokenize_into().
    std::vector<std::string_view> toks;
    toks.reserve(kMinsertLevelTokens + 1);
    for (uint16_t i = 0; i < args.n_levels; ++i) {
        tokenize_into(lines[1 + i], toks);
        if (toks.size() < 2) {
            return refuse(cmd, "level line " + std::to_string(i + 1) +
                                   " needs a price and a quantity; a level line takes: " +
                                   std::string(kLevelLineUsage));
        }
        // A level line is not a command and has no row, but it has the same grammar and the same
        // silence: `100\t5\t1\tnotanumber` stored a level and answered `OK`. The refusal names the
        // line number too, because a batch is up to MAX_LEVELS lines and "somewhere in there" is
        // not an answer.
        if (toks.size() > kMinsertLevelTokens) {
            return refuse(cmd, "unexpected token '" + std::string(toks[kMinsertLevelTokens]) +
                                   "' on level line " + std::to_string(i + 1) +
                                   "; a level line takes: " + std::string(kLevelLineUsage));
        }

        MinsertArgs::Level lvl{0, 0, 1};
        const size_t line = static_cast<size_t>(i) + 1;
        if (!read_write_field(cmd, toks[0], lvl.price, kind, "price", line, kPriceUnit) ||
            !read_write_field(cmd, toks[1], lvl.qty, kind, "quantity", line) ||
            (toks.size() >= 3 &&
             !read_write_field(cmd, toks[2], lvl.count, kind, "count", line))) {
            return cmd;
        }

        args.levels.push_back(lvl);
    }

    // No DEBUG line for an accepted block: this is the ingest path, and the engine logs what a
    // replacement removed where it knows it.
    cmd.type = kind;
    cmd.minsert_args = std::move(args);
    return cmd;
}

// ── format_command ────────────────────────────────────────────────────────────

std::string format_command(const Command& cmd) {
    switch (cmd.type) {
    case CommandType::SELECT:
        return cmd.raw_sql + "\n";

    case CommandType::INSERT: {
        const auto& a = cmd.insert_args;
        std::string out = "INSERT ";
        out += a.symbol;
        out += ' ';
        out += a.exchange;
        out += ' ';
        out += (a.side == 0) ? "bid" : "ask";
        out += ' ';
        out += std::to_string(a.price);
        out += ' ';
        out += std::to_string(a.qty);
        out += ' ';
        out += std::to_string(a.count);
        // Emitted only when the sender gave one, so a round trip through this function does not
        // turn "stamp it on arrival" into a fixed instant - which is what a formatter that filled
        // the field in would do the first time anything replayed a command (#105).
        if (a.timestamp_ns) {
            out += ' ';
            out += std::to_string(*a.timestamp_ns);
        }
        out += '\n';
        return out;
    }

    case CommandType::MINSERT:
    case CommandType::MREPLACE: {
        const auto& a = cmd.minsert_args;
        std::string out = cmd.type == CommandType::MREPLACE ? "MREPLACE " : "MINSERT ";
        out += a.symbol;
        out += ' ';
        out += a.exchange;
        out += ' ';
        out += (a.side == 0) ? "bid" : "ask";
        out += ' ';
        out += std::to_string(a.n_levels);
        if (a.timestamp_ns) {
            out += ' ';
            out += std::to_string(*a.timestamp_ns);
        }
        out += '\n';
        for (const auto& lvl : a.levels) {
            out += std::to_string(lvl.price);
            out += ' ';
            out += std::to_string(lvl.qty);
            out += ' ';
            out += std::to_string(lvl.count);
            out += '\n';
        }
        return out;
    }

    case CommandType::BOOK: {
        const auto& a = cmd.book_args;
        // The depth is emitted only when one was given, for the reason `INSERT`'s timestamp is:
        // a formatter that filled it in would turn "everything the side has" into a fixed number
        // the first time anything round-tripped a command, and the fuzzer's oracle compares these
        // structures field by field (#38, #105).
        std::string out = "BOOK " + a.symbol + " " + a.exchange;
        if (a.depth != 0) {
            out += ' ';
            out += std::to_string(a.depth);
        }
        out += '\n';
        return out;
    }

    case CommandType::FLUSH:  return "FLUSH\n";
    case CommandType::PING:   return "PING\n";
    case CommandType::STATUS: return "STATUS\n";
    case CommandType::ROLE:   return "ROLE\n";
    case CommandType::FAILOVER:
        return "FAILOVER " + cmd.target_node_id + "\n";
    case CommandType::QUIT:   return "QUIT\n";
    case CommandType::COMPRESS: return "COMPRESS LZ4\n";
    case CommandType::AUTH:
        if (cmd.auth_identity.empty()) return "AUTH\n";
        return "AUTH " + cmd.auth_identity + " " + cmd.auth_response + "\n";
    case CommandType::SHARD_MAP:  return "SHARD_MAP\n";
    case CommandType::SHARD_INFO: return "SHARD_INFO\n";
    case CommandType::MIGRATE:
        return "MIGRATE " + cmd.migrate_symbol + " " + cmd.migrate_target_shard + "\n";
    case CommandType::ADOPT:
        return "ADOPT " + cmd.migrate_symbol + " " + cmd.adopt_action +
               (cmd.adopt_source_shard.empty() ? std::string() : " " + cmd.adopt_source_shard) + "\n";
    case CommandType::MM_PEERS:  return "MM_PEERS\n";
    case CommandType::BACKUP: return cmd.backup_status ? "BACKUP STATUS\n" : "BACKUP\n";
    case CommandType::RINGS:
        return cmd.ring_bytes != 0 ? "RINGS " + std::to_string(cmd.ring_bytes) + "\n" : "RINGS\n";
    case CommandType::SUBSCRIBE:
        return cmd.subscribe_sql + "\n";

    case CommandType::UNSUBSCRIBE:
        if (cmd.unsubscribe_id != 0) {
            return "UNSUBSCRIBE " + std::to_string(cmd.unsubscribe_id) + "\n";
        }
        return "UNSUBSCRIBE\n";

    case CommandType::MM_CONFLICTS:
        if (cmd.mm_conflicts_limit != 100) {
            return "MM_CONFLICTS " + std::to_string(cmd.mm_conflicts_limit) + "\n";
        }
        return "MM_CONFLICTS\n";
    case CommandType::UNKNOWN: return "";
    }
    return "";
}

} // namespace ob
