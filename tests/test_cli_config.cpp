// Configuration file support (#32). Spec: smart-data-engine-workspace/specs/config-file/.
//
// The file is rewritten into synthetic argv and handed to the existing flag parser, so a config key
// *is* a flag name by construction, type validation and its message stay in one place, and
// precedence falls out of argument order because the parser assigns rather than accumulates.
//
// Two static tests hold the two lists this needs against the parser's own source. They are the
// reason the design is safe: a hand-written list with nothing checking it falls behind at the first
// flag added in a hurry, and the symptom is a config key an operator wrote that does nothing.

#include "orderbook/machine.hpp"
#include "orderbook/tcp_server.hpp"
#include "test_temp_dirs.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <filesystem>
#include <map>
#include <optional>
#include <fstream>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

namespace {

std::filesystem::path write_config(const std::string& body, const std::string& name) {
    const auto path = ob::test::own_temp_file("ob_cfg_" + name + "_", ".conf");
    std::ofstream out(path);
    out << body;
    return path;
}

std::string read_source(const char* relative) {
    const std::filesystem::path path = std::filesystem::path(OB_SOURCE_DIR) / relative;
    std::ifstream in(path);
    return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

/// `text` with every `//` comment cut, line by line. A `//` inside a string literal is cut too,
/// which can only hide a read, never invent one.
std::string without_comments(const std::string& text) {
    std::string out;
    std::istringstream in(text);
    std::string line;
    while (std::getline(in, line)) {
        out += line.substr(0, line.find("//"));
        out += '\n';
    }
    return out;
}

/// The members of `struct ServerConfig` in `header`, in declaration order: every line between the
/// struct's opening and the first `};` at column 0 that declares one name and ends with `;`.
std::vector<std::string> config_fields(const std::string& header) {
    std::vector<std::string> fields;
    const std::size_t start = header.find("\nstruct ServerConfig {");
    if (start == std::string::npos) return fields;
    const std::size_t end = header.find("\n};", start);
    std::istringstream body(without_comments(header.substr(start, end - start)));
    const std::regex member(R"(^\s+[\w:<>,\s]*?[\w>]\s+(\w+)\s*(\{[^}]*\})?\s*;\s*$)");
    std::string line;
    while (std::getline(body, line)) {
        std::smatch m;
        if (std::regex_match(line, m, member)) fields.push_back(m[1].str());
    }
    return fields;
}

/// Whether `code` reads `field` as a member: `.field` or `->field`, not followed by more of an
/// identifier. A name another struct shares reads as a read, so this can pass a dead field whose
/// name collides with a live one elsewhere, and cannot fail a field something reads.
bool reads_member(const std::string& code, const std::string& field) {
    for (const std::string& prefix : {std::string("."), std::string("->")}) {
        const std::string needle = prefix + field;
        for (std::size_t at = code.find(needle); at != std::string::npos;
             at = code.find(needle, at + 1)) {
            const std::size_t after = at + needle.size();
            const bool longer = after < code.size() &&
                                (std::isalnum(static_cast<unsigned char>(code[after])) ||
                                 code[after] == '_');
            if (!longer) return true;
        }
    }
    return false;
}

/// `source` with the top-level function whose definition starts with `signature` cut out, from
/// that line to the first `}` at column 0 after it. False when there is no such function.
bool cut_function(std::string& source, const std::string& signature) {
    const std::size_t start = source.find("\n" + signature);
    if (start == std::string::npos) return false;
    const std::size_t end = source.find("\n}\n", start);
    if (end == std::string::npos) return false;
    source.erase(start, end + 3 - start);
    return true;
}

/// `source` without the two functions whose job is to write `ServerConfig` and to print it back,
/// or empty when either is missing — so a rename cannot quietly turn every write into a read.
std::string without_parser(std::string source) {
    if (!cut_function(source, "ResolvedConfig resolve_cli_args(")) return {};
    if (!cut_function(source, "std::string format_config(")) return {};
    return source;
}

}  // namespace

// ── Precedence ────────────────────────────────────────────────────────────────

TEST(CliConfig, AFileSetsAValue) {
    const auto path = write_config("port = 15001\ndata-dir = /tmp/ob-cfg\n", "basic");
    const auto args = ob::config_file_to_args(path.string());
    ASSERT_EQ(args.size(), 4u);
    EXPECT_EQ(args[0], "--port");
    EXPECT_EQ(args[1], "15001");
    EXPECT_EQ(args[2], "--data-dir");
    EXPECT_EQ(args[3], "/tmp/ob-cfg");
    std::filesystem::remove(path);
}

TEST(CliConfig, CommentsAndBlankLinesAreIgnoredIncludingAfterAValue) {
    const auto path = write_config(
        "# leading comment\n"
        "\n"
        "port = 15002    # why this port\n"
        "   \n"
        "# trailing comment\n",
        "comments");
    const auto args = ob::config_file_to_args(path.string());
    ASSERT_EQ(args.size(), 2u);
    EXPECT_EQ(args[1], "15002") << "the comment was taken as part of the value";
    std::filesystem::remove(path);
}

TEST(CliConfig, ABooleanTrueEmitsTheFlagAndFalseEmitsNothing) {
    const auto path = write_config("read-only = true\nmulti-master = false\n", "bool");
    const auto args = ob::config_file_to_args(path.string());
    ASSERT_EQ(args.size(), 1u);
    EXPECT_EQ(args[0], "--read-only");
    std::filesystem::remove(path);
}

TEST(CliConfig, AValuedFlagPassesItsValueThroughEvenWhenItLooksBoolean) {
    // `failover-enabled` takes a value on the command line, so the file passes it through and the
    // parser validates it — which is the design's whole point: one validation, one message.
    //
    // This test replaced one asserting that a `--no-failover-enabled` negation was emitted. That
    // negation was added on the belief that the command line could not turn failover off, read from
    // the default rather than from the parser's branch, and the static test below deleted the
    // feature by disagreeing with the list I had written myself.
    const auto path = write_config("failover-enabled = false\n", "valued-bool");
    const auto args = ob::config_file_to_args(path.string());
    ASSERT_EQ(args.size(), 2u);
    EXPECT_EQ(args[0], "--failover-enabled");
    EXPECT_EQ(args[1], "false");
    std::filesystem::remove(path);
}

TEST(CliConfig, KeysSeenAreConfigKeysNotEmittedFlags) {
    // Provenance is reported against what the operator wrote. Recording `no-failover-enabled` would
    // make `--print-config` say the key they set came from the default, which is the single thing
    // that flag exists not to do.
    const auto path = write_config("failover-enabled = false\n", "keys");
    std::set<std::string> keys;
    ob::config_file_to_args(path.string(), &keys);
    EXPECT_EQ(keys, std::set<std::string>{"failover-enabled"});
    std::filesystem::remove(path);
}

// ── Refusals ──────────────────────────────────────────────────────────────────
//
// Each is a process exit, because a config file with a mistake in it must not start a server — the
// same rule as #36, where a mistyped flag did.

TEST(CliConfigDeath, AnUnknownKeyIsRefusedAndSuggestsCloseOnes) {
    const auto path = write_config("prot = 15003\n", "unknown");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1), "port");
    std::filesystem::remove(path);
}

TEST(CliConfigDeath, AMissingFileIsRefusedRatherThanIgnored) {
    // Falling back to defaults would mean a node running a configuration nobody knows about.
    EXPECT_EXIT(ob::config_file_to_args("/tmp/ob-cfg-does-not-exist.conf"),
                ::testing::ExitedWithCode(1), "cannot open config file");
}

TEST(CliConfigDeath, ALineWithoutAnEqualsIsRefusedWithItsNumber) {
    const auto path = write_config("port = 15004\nthis is not a setting\n", "noequals");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1), ":2:");
    std::filesystem::remove(path);
}

TEST(CliConfigDeath, ADuplicateKeyIsRefusedRatherThanLastWins) {
    // Last-wins is a silent choice between two things the operator wrote.
    const auto path = write_config("port = 15005\nport = 15006\n", "dup");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1),
                "set more than once");
    std::filesystem::remove(path);
}

TEST(CliConfigDeath, ANonBooleanValueForABooleanKeyIsRefused) {
    const auto path = write_config("read-only = yes\n", "yes");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1),
                "takes true or false");
    std::filesystem::remove(path);
}

TEST(CliConfigDeath, AnEmptyValueIsRefused) {
    const auto path = write_config("data-dir =\n", "emptyvalue");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1), "no value");
    std::filesystem::remove(path);
}

TEST(CliConfigDeath, ConfigInsideAConfigFileIsRefused) {
    // A chain nobody can debug, and self-reference is a loop. Refused outright rather than
    // depth-limited, because a depth limit answers "how deep" rather than "why".
    const auto path = write_config("config = /tmp/other.conf\n", "chain");
    EXPECT_EXIT(ob::config_file_to_args(path.string()), ::testing::ExitedWithCode(1),
                "cannot be set from inside");
    std::filesystem::remove(path);
}

// ── The profile, and what --print-config says it did (#144) ───────────────────
//
// A profile is a named set of the knobs, so the interesting question is not what it sets but
// **which answer it gives about where a value came from**: `--print-config` exists to answer "what
// is this node doing", and a value the profile chose reported as a default is the one thing it must
// not say. The provenance is checked through `format_config()` as well as through the map, because
// the map is what the rendering reads and the rendering is what an operator pastes into a report.

namespace {

ob::ResolvedConfig resolve(std::vector<std::string> args) {
    args.insert(args.begin(), "ob_tcp_server");
    std::vector<char*> argv;
    for (auto& a : args) argv.push_back(a.data());
    return ob::resolve_cli_args(static_cast<int>(argv.size()), argv.data());
}

}  // namespace

TEST(WalDirInConfig, TheFlagAndTheFileNameTheWalsDirectory) {
    // #186: the WAL on a filesystem of its own. Unset, it is the data directory, and --print-config
    // says which it is either way.
    EXPECT_EQ(resolve({"--data-dir", "/srv/ob", "--wal-dir", "/srv/ob-wal"}).config.wal_dir,
              "/srv/ob-wal");
    EXPECT_EQ(resolve({"--data-dir", "/srv/ob"}).config.wal_dir, "");
    const auto path = write_config("data-dir = /srv/ob\nwal-dir = /srv/ob-wal\n", "waldir");
    const std::string file = path.string();
    EXPECT_EQ(resolve({"--config", file}).config.wal_dir, "/srv/ob-wal");
    const std::string printed = ob::format_config(resolve({"--data-dir", "/srv/ob"}));
    EXPECT_NE(printed.find("wal-dir"), std::string::npos) << printed;
    EXPECT_NE(printed.find("/srv/ob"), std::string::npos) << printed;
    std::filesystem::remove(path);
}

TEST(AdvertiseHostInConfig, ALoopbackAddressWithACoordinatorElsewhereIsNamed) {
    // #217: the documented procedure for a cluster across hosts set the coordinator and not the
    // advertised address, so every node published 127.0.0.1 and every peer on another host dialled
    // itself. The start says so, naming the endpoint that makes the address wrong.
    const auto with = [](std::vector<std::string> extra) {
        std::vector<std::string> args = {"--node-id", "n1"};
        args.insert(args.end(), extra.begin(), extra.end());
        return ob::remote_coordinator_for_loopback_advertise(resolve(args).config);
    };
    EXPECT_EQ(with({"--coordinator-endpoints", "http://10.0.0.1:2379"}), "http://10.0.0.1:2379");
    EXPECT_EQ(with({"--coordinator-endpoints", "http://127.0.0.1:2379,http://10.0.0.2:2379"}),
              "http://10.0.0.2:2379")
        << "one endpoint on another machine is enough";
    EXPECT_EQ(with({"--coordinator-endpoints", "http://10.0.0.1:2379", "--advertise-host", "localhost"}),
              "http://10.0.0.1:2379");
    // The controls: an address peers can reach, a coordinator on this machine, no coordinator. The
    // first listens there too - announced at 10.0.0.11 with its client port on 127.0.0.1, a node does
    // not start since #256.
    EXPECT_EQ(with({"--coordinator-endpoints", "http://10.0.0.1:2379", "--advertise-host", "10.0.0.11",
                    "--bind", "10.0.0.11"}),
              "");
    EXPECT_EQ(with({"--coordinator-endpoints", "http://127.0.0.1:2379"}), "");
    EXPECT_EQ(with({"--coordinator-endpoints", "http://localhost:2379"}), "");
    EXPECT_EQ(with({}), "");
}

TEST(AdvertiseHostInConfig, TheFlagAndTheFileNameTheHostPublished) {
    // #175, #195: the host this node publishes to the coordinator - in the shard map and the leader
    // key - was 127.0.0.1, fixed. It still is by default.
    EXPECT_EQ(resolve({}).config.advertise_host, "127.0.0.1");
    EXPECT_EQ(resolve({"--advertise-host", "10.1.2.3"}).config.advertise_host, "10.1.2.3");
    const auto path = write_config("advertise-host = db-7.internal\n", "advertise");
    EXPECT_EQ(resolve({"--config", path.string()}).config.advertise_host, "db-7.internal");
    const std::string printed = ob::format_config(resolve({"--advertise-host", "10.1.2.3"}));
    EXPECT_NE(printed.find("advertise-host"), std::string::npos) << printed;
    EXPECT_NE(printed.find("10.1.2.3"), std::string::npos) << printed;
    std::filesystem::remove(path);
}

TEST(MachineInConfig, ResolvingTheConfigurationReadsTheMachine) {
    // Stage 3: the CPUs this process can use are read where the rest of the configuration is
    // resolved, so the log line and --print-config describe what the node was sized against. The
    // same process a moment apart sees the same machine.
    const auto resolved = resolve({});
    const ob::MachineResources now = ob::detect_machine(ob::read_system_view());
    EXPECT_GE(resolved.machine.usable_cpus, 1u);
    EXPECT_EQ(resolved.machine.usable_cpus, now.usable_cpus);
    EXPECT_EQ(resolved.machine.reason, now.reason);
}

TEST(MachineInConfig, PrintConfigSaysWhatWasFound) {
    // A machine written by hand, so the line checked is the one this function renders and not the
    // description of whatever runner the test is on.
    ob::ResolvedConfig resolved = resolve({});
    resolved.machine.usable_cpus = 3;
    resolved.machine.reason      = "3 usable CPUs: affinity 8, cgroup v2 limit 3.50 CPUs (x)";
    const std::string printed = ob::format_config(resolved);
    EXPECT_NE(printed.find("# machine: 3 usable CPUs: affinity 8, cgroup v2 limit 3.50 CPUs (x)\n"),
              std::string::npos)
        << printed;
}

TEST(IoProfile, BoostSetsTheSpinAndSaysItWasTheProfile) {
    const auto resolved = resolve({"--profile", "boost"});
    // What the rule gives on this machine: the window where the process has a CPU to spare, zero
    // on a single CPU - so the test holds on a one-CPU runner and says which of the two it met.
    const ob::BoostChoice choice = ob::choose_boost(resolved.machine);
    EXPECT_EQ(resolved.config.io_spin_us, choice.io_spin_us) << choice.reason;
    ASSERT_EQ(resolved.origin.count("io-spin-us"), 1u)
        << "a value the profile chose reported as a default is what --print-config exists not to do";
    EXPECT_EQ(resolved.origin.at("io-spin-us"), ob::Origin::Profile);
    // The rendered line, not merely the word: the provenance an operator reads has to be attached
    // to *this* key, and a search for the word alone would be satisfied by the `profile` line
    // below it.
    const std::string printed = ob::format_config(resolved);
    const std::size_t at = printed.find("io-spin-us");
    ASSERT_NE(at, std::string::npos) << printed;
    const std::string rendered = printed.substr(at, printed.find('\n', at) - at);
    // The value derived from the rule, not a literal. A mutation retuning `kBoostSpinUs` to 200 us
    // - inside the window the unit tests state as legitimate, and therefore the control that has
    // to **survive** - killed the first version of this line, which is pitfall 324's mistake
    // committed in the test written to honour it.
    EXPECT_NE(rendered.find(" " + std::to_string(choice.io_spin_us) + " "), std::string::npos)
        << rendered;
    EXPECT_NE(rendered.find("(profile)"), std::string::npos) << rendered;
}

TEST(IoProfile, AValueTheOperatorGaveWinsOverTheProfile) {
    const auto resolved = resolve({"--profile", "boost", "--io-spin-us", "7"});
    EXPECT_EQ(resolved.config.io_spin_us, 7u)
        << "the profile overwrote a value the operator asked for";
    EXPECT_EQ(resolved.origin.at("io-spin-us"), ob::Origin::CommandLine);
    // Order must not decide it either: the profile is applied after the whole command line, so it
    // sees what was set regardless of which side of it the flag appeared on.
    const auto reversed = resolve({"--io-spin-us", "7", "--profile", "boost"});
    EXPECT_EQ(reversed.config.io_spin_us, 7u);
    EXPECT_EQ(reversed.origin.at("io-spin-us"), ob::Origin::CommandLine);
}

TEST(IoProfile, EcoChangesNothing) {
    // The control: without it, a profile block that set the knobs unconditionally would pass every
    // test above. eco is the engine as it was before either knob, so it sets neither, and the
    // values are the struct's own.
    const auto named = resolve({"--profile", "eco"});
    EXPECT_EQ(named.config.io_spin_us, 0u);
    EXPECT_EQ(named.config.io_threads, 1u);
    EXPECT_EQ(named.origin.count("io-spin-us"), 0u)
        << "eco set a value, so it is not the old engine under another name";
    EXPECT_EQ(named.origin.count("io-threads"), 0u)
        << "eco set a value, so it is not the old engine under another name";
    EXPECT_EQ(named.config.io_spin_us, ob::ServerConfig{}.io_spin_us);
    EXPECT_EQ(named.config.io_threads, ob::ServerConfig{}.io_threads);
}

TEST(IoProfile, BoostIsTheCommandLinesDefault) {
    // Stage 4 of #151. A server started with no profile is sized to the machine it runs on, and
    // --print-config says the profile is the default and the two numbers are the profile's.
    const auto silent = resolve({});
    EXPECT_EQ(silent.config.profile, "boost");
    EXPECT_EQ(silent.origin.count("profile"), 0u) << "boost is the default, not something set";
    const ob::BoostChoice choice = ob::choose_boost(silent.machine);
    EXPECT_EQ(silent.config.io_threads, choice.io_threads);
    EXPECT_EQ(silent.config.io_spin_us, choice.io_spin_us);
    ASSERT_EQ(silent.origin.count("io-threads"), 1u);
    ASSERT_EQ(silent.origin.count("io-spin-us"), 1u);
    EXPECT_EQ(silent.origin.at("io-threads"), ob::Origin::Profile);
    EXPECT_EQ(silent.origin.at("io-spin-us"), ob::Origin::Profile);
}

TEST(IoProfile, PrintConfigSaysWhatTheProfileChoseAndWhy) {
    // The two numbers a profile sets are never printed without the sentence that says why they
    // are what they are, under the machine they were chosen for.
    const auto silent = resolve({});
    const std::string printed = ob::format_config(silent);
    const std::string expected = "# profile boost: " + ob::choose_boost(silent.machine).reason + "\n";
    EXPECT_NE(printed.find(expected), std::string::npos) << printed;
    EXPECT_LT(printed.find("# machine: "), printed.find("# profile boost: ")) << printed;

    const auto eco = resolve({"--profile", "eco"});
    EXPECT_NE(ob::format_config(eco).find("# profile eco: 1 client event loop, blocking between events\n"),
              std::string::npos)
        << ob::format_config(eco);
}

TEST(IoProfile, TheOperatorsLoopsWinAndTheProfileLineSaysSo) {
    const auto resolved = resolve({"--io-threads", "2"});
    EXPECT_EQ(resolved.config.io_threads, 2u);
    EXPECT_EQ(resolved.origin.at("io-threads"), ob::Origin::CommandLine);
    // The spin is still the profile's: overriding one knob does not switch the profile off.
    EXPECT_EQ(resolved.origin.at("io-spin-us"), ob::Origin::Profile);
    EXPECT_NE(resolved.profile_choice.find("(io-threads set by the operator)"), std::string::npos)
        << resolved.profile_choice;
    EXPECT_EQ(resolved.profile_choice.find("io-spin-us set by the operator"), std::string::npos)
        << resolved.profile_choice;
}

// ── The boost rule, on machines written as literals (stage 4 of #151) ─────────
//
// `choose_boost()` is pure, so every case the measurement decided is a machine written down here
// rather than a machine to go and find - including the single CPU and the cgroup limits that the
// runners this suite is on do not have.

namespace {

ob::MachineResources machine_of(unsigned affinity, std::optional<double> quota, unsigned usable) {
    // All three written by the caller: deriving `usable` here would be a second copy of
    // detect_machine()'s arithmetic, and a test that agrees with a copy tests the copy.
    ob::MachineResources m;
    m.affinity_cpus = affinity;
    m.quota_cpus    = quota;
    m.usable_cpus   = usable;
    m.reason        = "written by the test";
    return m;
}

}  // namespace

TEST(BoostRule, OneLoopPerUsableCpu) {
    for (unsigned cpus : {1u, 2u, 3u, 4u, 8u, 16u}) {
        EXPECT_EQ(ob::choose_boost(machine_of(cpus, std::nullopt, cpus)).io_threads, cpus)
            << cpus << " usable CPUs";
    }
}

TEST(BoostRule, TheLoopsStopAtTheCeilingTheFlagHas) {
    EXPECT_EQ(ob::choose_boost(machine_of(200, std::nullopt, 200)).io_threads, ob::kMaxIoThreads);
    EXPECT_EQ(ob::choose_boost(machine_of(64, std::nullopt, 64)).io_threads, 64u);
}

TEST(BoostRule, SpinsWhereTheProcessHasACpuToSpare) {
    const ob::BoostChoice c = ob::choose_boost(machine_of(4, std::nullopt, 4));
    EXPECT_EQ(c.io_threads, 4u);
    EXPECT_EQ(c.io_spin_us, ob::kBoostSpinUs);
    EXPECT_EQ(c.reason, "4 client event loops, one per usable CPU, and a " +
                            std::to_string(ob::kBoostSpinUs) +
                            " µs spin window; a scan pool of 4 threads, a query's segments divided "
                            "while a CPU is left over");
}

TEST(BoostRule, NoSpinOnTheOnlyCpuTheProcessMayRunOn) {
    // Measured: a client sharing that CPU had a p99 of 5.9 µs without the spin and 13.7 µs with
    // a 10 µs window - the spinning loop holds the CPU the client needs until the window closes.
    const ob::BoostChoice c = ob::choose_boost(machine_of(1, std::nullopt, 1));
    EXPECT_EQ(c.io_threads, 1u);
    EXPECT_EQ(c.io_spin_us, 0u);
    EXPECT_EQ(c.reason, "1 client event loop, one per usable CPU, and no spin: the only CPU this "
                        "process may run on is shared with its flush, the kernel and any client on "
                        "this machine; no scan pool: one CPU leaves a scan none to spare");
}

TEST(BoostRule, BoostSetsAScanPoolOfOneThreadPerUsableCpu) {
    // #249: since a scan divides only while a CPU is left over from the client loops, and a writer
    // beside the pool keeps its rate (#248), boost gives the pool a thread per usable CPU - none on
    // one CPU, where a scan never has one to spare from its own loop. eco leaves it at 0, and a value
    // given is the operator's under either.
    EXPECT_EQ(ob::choose_boost(machine_of(4, std::nullopt, 4)).scan_threads, 4u);
    EXPECT_EQ(ob::choose_boost(machine_of(2, std::nullopt, 2)).scan_threads, 2u);
    EXPECT_EQ(ob::choose_boost(machine_of(1, std::nullopt, 1)).scan_threads, 0u);
    EXPECT_EQ(ob::choose_boost(machine_of(200, std::nullopt, 200)).scan_threads, ob::kMaxScanThreads);
    const auto silent = resolve({});
    EXPECT_EQ(silent.config.scan_threads, ob::choose_boost(silent.machine).scan_threads);
    ASSERT_EQ(silent.origin.count("scan-threads"), 1u);
    EXPECT_EQ(silent.origin.at("scan-threads"), ob::Origin::Profile);
    EXPECT_EQ(silent.config.usable_cpus, std::max(1u, silent.machine.usable_cpus));
    const auto eco = resolve({"--profile", "eco"});
    EXPECT_EQ(eco.config.scan_threads, 0u);
    EXPECT_EQ(eco.origin.count("scan-threads"), 0u);
    const auto given = resolve({"--scan-threads", "2"});
    EXPECT_EQ(given.config.scan_threads, 2u);
    EXPECT_EQ(given.origin.at("scan-threads"), ob::Origin::CommandLine);
    EXPECT_NE(ob::format_config(given).find("scan-threads"), std::string::npos);
    const auto off = resolve({"--scan-threads", "0"});
    EXPECT_EQ(off.config.scan_threads, 0u) << "an operator's 0 lost to the profile";
}

// The usage line and the flag table are independent of choose_boost(). Check each
// entry in isolation so that a correct paragraph elsewhere cannot mask a stale default.
TEST(CliConfigStatic, ScanThreadDefaultsMatchTheProfiles) {
    const auto check = [](const std::string& text, const std::string& marker) {
        const auto start = text.find(marker);
        ASSERT_NE(start, std::string::npos) << marker;
        const auto line = text.substr(start, text.find('\n', start) - start);
        EXPECT_NE(line.find("boost: one per usable CPU"), std::string::npos) << line;
        EXPECT_NE(line.find("0 on one CPU"), std::string::npos) << line;
        EXPECT_NE(line.find("eco: 0"), std::string::npos) << line;
        EXPECT_NE(line.find("0 to " + std::to_string(ob::kMaxScanThreads)), std::string::npos) << line;
    };
    check(ob::format_usage("ob_tcp_server"), "  --scan-threads ");
    check(read_source("docs/cli.md"), "| `--scan-threads` |");
}

TEST(BoostRule, NoSpinUnderALimitThatBinds) {
    // A limit below the mask is the loops' floor, so it never leaves a CPU of time beyond them.
    const ob::BoostChoice one = ob::choose_boost(machine_of(4, 1.5, 1));
    EXPECT_EQ(one.io_threads, 1u);
    EXPECT_EQ(one.io_spin_us, 0u);
    EXPECT_NE(one.reason.find("a cgroup limit of 1.50 CPUs"), std::string::npos) << one.reason;

    const ob::BoostChoice two = ob::choose_boost(machine_of(8, 2.5, 2));
    EXPECT_EQ(two.io_threads, 2u);
    EXPECT_EQ(two.io_spin_us, 0u) << two.reason;
}

TEST(BoostRule, ALimitThatLeavesACpuBeyondTheLoopsDoesNotStopTheSpin) {
    // The boundary on both sides: a limit of exactly loops + 1 leaves one CPU of time, a hair
    // under it does not. A limit above the mask does not bind at all.
    EXPECT_EQ(ob::choose_boost(machine_of(4, 5.0, 4)).io_spin_us, ob::kBoostSpinUs);
    EXPECT_EQ(ob::choose_boost(machine_of(4, 4.99, 4)).io_spin_us, 0u);
    EXPECT_EQ(ob::choose_boost(machine_of(4, 8.0, 4)).io_spin_us, ob::kBoostSpinUs);
    EXPECT_EQ(ob::choose_boost(machine_of(4, 8.0, 4)).io_threads, 4u);
}

TEST(IoProfile, AnUnknownNameIsRefusedRatherThanReadAsTheDefault) {
    // #27 and #36 in a new place: a parser that ignores what it does not understand hides operator
    // mistakes, and here the mistake is silent in the worst direction - a node started in eco that
    // its operator believes is in boost.
    EXPECT_EXIT(resolve({"--profile", "bost"}), ::testing::ExitedWithCode(1),
                "unknown --profile 'bost'");
}

TEST(SegmentFormat, TwoThreeOrFourAndThreeUnlessGiven) {
    // #250: format 4 is written only where it is asked for, since v0.1.0 does not read it, and a
    // value the parser does not know is refused rather than read as the default: a node meant to
    // write what the build before reads must not write what it cannot because of a typo.
    EXPECT_EQ(resolve({}).config.segment_format, 3u);
    EXPECT_EQ(resolve({"--segment-format", "2"}).config.segment_format, 2u);
    EXPECT_EQ(resolve({"--segment-format", "4"}).config.segment_format, 4u);
    EXPECT_EXIT(resolve({"--segment-format", "5"}), ::testing::ExitedWithCode(1),
                "--segment-format expects 2, 3 or 4, got '5'");
}

// ── The two lists, against the parser's own source ────────────────────────────

TEST(CliConfigStatic, KnownFlagsMatchTheParser) {
    // A config key is a flag name, so the list of keys must be the list of flags. Derived from the
    // source rather than trusted, because the failure mode of a stale list is a key an operator
    // wrote that silently does nothing.
    const std::string source = read_source("src/tcp_server.cpp");
    ASSERT_FALSE(source.empty()) << "cannot read src/tcp_server.cpp";

    // Only the parser's own branches, so the comment block above it that documents the old defects
    // does not count as flags.
    const size_t parser = source.find("ResolvedConfig resolve_cli_args(");
    ASSERT_NE(parser, std::string::npos);
    const std::string body = source.substr(parser);

    std::set<std::string> in_source;
    const std::regex pattern(R"(arg == \"--([a-z0-9-]+)\")");
    for (auto it = std::sregex_iterator(body.begin(), body.end(), pattern);
         it != std::sregex_iterator(); ++it) {
        in_source.insert((*it)[1].str());
    }

    const std::set<std::string> declared(ob::known_flags().begin(), ob::known_flags().end());
    EXPECT_EQ(in_source, declared)
        << "known_flags() and the parser disagree. A flag the parser accepts and the list omits is "
           "a config key that refuses to load; a key in the list the parser does not accept is a "
           "key that loads and does nothing.";
}

TEST(CliConfigStatic, EveryParsedValueIsReadByTheServer) {
    // The link after the one above. A flag the parser accepts becomes a `ServerConfig` field, and
    // a field nothing reads is a flag that loads and does nothing. `--workers` was that from the
    // first commit to #149: parsed into `worker_threads`, printed back by --print-config,
    // documented as "Number of worker threads (default: 4)", and read by nothing. The lists above
    // agreed with the parser the whole time, because the parser was never what was missing.
    //
    // "Read" is `.field` or `->field` anywhere in `src/`, `tools/` or `include/`, outside the two
    // functions whose job is to write the struct and print it back.
    //
    // What this cannot see, and #147 was: a field read only by code the binary does not build. The
    // three io_uring flags were read in `src/io_uring_server.cpp` and did nothing in the epoll
    // binary, and a read in any source file counts here.

    // The rule's own cases, through the functions the tree goes through.
    {
        const std::string header =
            "\nstruct ServerConfig {\n"
            "    int         used{1};\n"
            "    std::vector<std::string> also_used;   // a comment naming .dead\n"
            "    int         dead{2};\n"
            "    bool        method() const;\n"
            "};\n";
        const std::vector<std::string> fields = config_fields(header);
        ASSERT_EQ(fields, (std::vector<std::string>{"used", "also_used", "dead"}));
        // A server source with the two writers in it, which is the shape of `src/tcp_server.cpp`.
        const std::string server = without_parser(
            "\nResolvedConfig resolve_cli_args(int argc, char* argv[]) {\n"
            "    config.dead = 1;\n"
            "}\n"
            "\nstd::string format_config(const ResolvedConfig& resolved) {\n"
            "    return std::to_string(resolved.config.dead);\n"
            "}\n"
            "\nvoid run(const ServerConfig& c) { go(c.used); }\n");
        ASSERT_FALSE(server.empty());
        const std::string code = without_comments(
            server +
            "void more(const Server* s) { for (auto& e : s->config_->also_used) {} }\n"
            "// c.dead in a comment is not a read\n"
            "int x = y.deadline;\n");
        std::vector<std::string> unread;
        for (const auto& f : fields) {
            if (!reads_member(code, f)) unread.push_back(f);
        }
        ASSERT_EQ(unread, (std::vector<std::string>{"dead"}))
            << "the rule misreads its own cases, so its verdict on the tree means nothing";
    }

    const std::vector<std::string> fields =
        config_fields(read_source("include/orderbook/tcp_server.hpp"));
    ASSERT_GT(fields.size(), 40u) << "found " << fields.size() << " fields in ServerConfig; the "
                                  << "declaration's shape changed and this rule is reading little";
    for (const char* known : {"port", "data_dir", "profile", "drain_timeout_ms"}) {
        ASSERT_NE(std::find(fields.begin(), fields.end(), known), fields.end()) << known;
    }

    std::string code;
    for (const char* dir : {"src", "tools", "include"}) {
        for (const auto& entry : std::filesystem::recursive_directory_iterator(
                 std::filesystem::path(OB_SOURCE_DIR) / dir)) {
            const std::string extension = entry.path().extension().string();
            if (!entry.is_regular_file() || (extension != ".cpp" && extension != ".hpp")) continue;
            std::ifstream in(entry.path());
            std::string source((std::istreambuf_iterator<char>(in)),
                               std::istreambuf_iterator<char>());
            const bool the_parser = entry.path().filename() == "tcp_server.cpp" &&
                                    entry.path().parent_path().filename() == "src";
            if (the_parser) {
                source = without_parser(source);
                ASSERT_FALSE(source.empty())
                    << "src/tcp_server.cpp no longer has resolve_cli_args() and format_config() "
                       "in the shape this rule cuts; without the cut, every write reads as a read";
            }
            code += without_comments(source);
        }
    }

    std::vector<std::string> unread;
    for (const auto& f : fields) {
        if (!reads_member(code, f)) unread.push_back(f);
    }
    // `profile` is a source of values, not a knob: the parser resolves it into the fields it names
    // (`io_threads` and `io_spin_us`), so its own value is only what --print-config reports. Pinned in both
    // directions, so a profile that grows a second code path takes itself off this list.
    EXPECT_EQ(unread, (std::vector<std::string>{"profile"}))
        << "a ServerConfig field is parsed and printed and read by nothing else, so its flag loads "
           "and does nothing. Either the server reads it, or the flag goes.";
}

TEST(CliConfigStatic, BooleanFlagsTakeNoValueInTheParser) {
    // A boolean is a flag whose branch never asks for a value. Derived, because getting this wrong
    // in either direction is silent: a boolean treated as valued swallows the next argument, and a
    // valued flag treated as boolean ignores its value.
    const std::string source = read_source("src/tcp_server.cpp");
    const size_t parser = source.find("ResolvedConfig resolve_cli_args(");
    ASSERT_NE(parser, std::string::npos);
    const std::string body = source.substr(parser);

    std::set<std::string> valueless;
    const std::regex pattern(R"(arg == \"--([a-z0-9-]+)\"\)\s*\{([^}]*)\})");
    for (auto it = std::sregex_iterator(body.begin(), body.end(), pattern);
         it != std::sregex_iterator(); ++it) {
        const std::string flag = (*it)[1].str();
        const std::string branch = (*it)[2].str();
        if (branch.find("cursor.value") == std::string::npos) valueless.insert(flag);
    }

    std::set<std::string> declared(ob::boolean_flags().begin(), ob::boolean_flags().end());
    // `print-config` takes no value and is a boolean for the file's purposes; `config` does take one.
    EXPECT_EQ(valueless, declared)
        << "boolean_flags() and the parser disagree about which flags take a value.";
}

TEST(CliConfigStatic, EveryValuelessBooleanDefaultsToFalse) {
    // The file expresses `false` for a valueless flag by emitting nothing, which is only sound while
    // absence means false. A default flipped to true would make that key accept `= false` and ignore
    // it — silently, which is the whole family of defect this file is about.
    const ob::ServerConfig defaults;
    const std::map<std::string, bool> defaults_by_key = {
        {"multi-master",         defaults.multi_master},
        {"read-only",            defaults.read_only},
        {"replication-compress", defaults.replication_compress},
        {"tls-client",           defaults.tls_client},
        {"tls-multi-master",     defaults.tls_multi_master},
        {"tls-replication",      defaults.tls_replication},
    };

    for (const std::string& key : ob::boolean_flags()) {
        if (key == "print-config") continue;   // not a configuration value; it exits the process
        const auto it = defaults_by_key.find(key);
        ASSERT_NE(it, defaults_by_key.end())
            << key << " is a valueless boolean flag and this test does not know its default. Add it "
                     "here rather than removing the check.";
        EXPECT_FALSE(it->second)
            << key << " defaults to true, so `" << key
            << " = false` in a config file emits nothing and is silently ignored. Either give the "
               "flag a value on the command line, or add an explicit negation.";
    }
}

// `--print-config` exists to be pasted into a ticket, and a flag it leaves out is a setting the ticket
// cannot show. It printed every one on 3 October 2026, with nothing holding it there.
TEST(CliConfig, PrintConfigShowsEveryFlagButTheTwoAboutItself) {
    const std::string printed = ob::format_config(resolve({}));
    for (const std::string& flag : ob::known_flags()) {
        if (flag == "config" || flag == "print-config") continue;
        EXPECT_NE(printed.find("\n  " + flag + " "), std::string::npos)
            << flag << " is a setting the parser accepts and --print-config does not show:\n"
            << printed;
    }
}

// `--help` was six hardcoded lines in `tools/ob_tcp_server.cpp` while the parser accepted forty
// flags. The omissions that matter most: `--config` and `--print-config`, which exist so that forty
// flags are manageable at all, and `--fsync-policy`, the durability setting in a database - which
// roadmap #33 had already found missing once, in the other direction. `--help` is the first command
// anybody runs against an unfamiliar binary, so what it omits is what the engine does not appear to
// have.
//
// Generating the text from `known_flags()` makes the drift impossible rather than absent, and this
// test is the half that points the other way: a flag with no description reaches the operator as
// `(undocumented)` and stops here first.
TEST(CliConfigStatic, EveryKnownFlagIsDocumented) {
    const std::string usage = ob::format_usage("ob_tcp_server");

    for (const std::string& flag : ob::known_flags()) {
        EXPECT_NE(usage.find("--" + flag), std::string::npos)
            << flag << " is accepted by the parser and absent from --help, so an operator reading "
                       "the one command everyone runs first cannot discover it";
    }

    EXPECT_EQ(usage.find("(undocumented)"), std::string::npos)
        << "a flag reached --help without a description. Add one to flag_help() in "
           "src/tcp_server.cpp; the placeholder is deliberately visible rather than blank, because "
           "a blank line reads as a flag that does not exist";

    EXPECT_NE(usage.find("--help"), std::string::npos);
}

// Two shapes, and the difference is visible to whoever reads the text: a flag taking a value shows
// its placeholder, a valueless boolean shows none. Getting this backwards teaches the operator to
// pass a value the parser will reject, or to omit one it needs.
TEST(CliConfigStatic, HelpShowsAPlaceholderForValueFlagsAndNoneForBooleans) {
    const std::string usage = ob::format_usage("ob_tcp_server");

    for (const std::string& flag : ob::boolean_flags()) {
        const auto position = usage.find("--" + flag);
        ASSERT_NE(position, std::string::npos) << flag;
        const auto line_end = usage.find('\n', position);
        const std::string line = usage.substr(position, line_end - position);
        EXPECT_EQ(line.find('<'), std::string::npos)
            << flag << " is a valueless boolean and --help shows it taking an argument: " << line;
    }

    // `port` takes a value, and the placeholder is the only thing in the text that says so.
    const auto position = usage.find("--port ");
    ASSERT_NE(position, std::string::npos);
    const auto line_end = usage.find('\n', position);
    EXPECT_NE(usage.substr(position, line_end - position).find('<'), std::string::npos)
        << "--port takes a value and --help does not show a placeholder for it";
}

// The values a flag accepts, taken from the parser rather than from what I remembered writing.
//
// This test exists because the first version of the generated help said `--fsync-policy` takes
// ALWAYS, INTERVAL or NEVER. The parser compares against `every`, `interval` and `none`, lower
// case and exactly - so two of the three documented values are refused, and the operator finds out
// when the server will not start. Documentation that names values the parser rejects is worse than
// no documentation, because it is followed.
//
// The two enum flags do not even share a case convention: `log-level = INFO` and
// `fsync-policy = interval`, both from the shipped `ob.conf`. That is exactly the kind of thing an
// operator gets wrong once per install, so both descriptions say which case they want.
//
// Limit worth stating: this only sees values the parser compares as literals in its own branch.
// `--log-level` delegates to `StructuredLogger::parse_level()`, so its four values are not visible
// here and are covered by the message in the parser instead.
TEST(CliConfigStatic, DocumentedEnumValuesAreTheOnesTheParserAccepts) {
    const std::string source = read_source("src/tcp_server.cpp");
    ASSERT_FALSE(source.empty());
    const size_t parser = source.find("ResolvedConfig resolve_cli_args(");
    ASSERT_NE(parser, std::string::npos);
    const std::string body = source.substr(parser);
    const std::string usage = ob::format_usage("ob_tcp_server");

    // Split the parser into one chunk per flag, so a literal is attributed to the flag whose
    // branch holds it.
    const std::regex branch(R"(arg == \"--([a-z0-9-]+)\")");
    std::vector<std::pair<std::string, size_t>> starts;
    for (auto it = std::sregex_iterator(body.begin(), body.end(), branch);
         it != std::sregex_iterator(); ++it) {
        starts.emplace_back((*it)[1].str(), static_cast<size_t>(it->position(0)));
    }
    ASSERT_GT(starts.size(), 30u) << "the branch scan found almost nothing, so it is not scanning";

    size_t checked = 0;
    for (size_t i = 0; i < starts.size(); ++i) {
        const std::string& flag = starts[i].first;
        const size_t from = starts[i].second;
        const size_t to = (i + 1 < starts.size()) ? starts[i + 1].second : body.size();
        const std::string chunk = body.substr(from, to - from);

        // Only comparisons against a value the flag itself carries, which is what an enum flag
        // looks like in this parser: `val == "every"`.
        const std::regex literal(R"((?:val|value|level|policy) == \"([a-z][a-z0-9_-]*)\")");
        std::set<std::string> accepted;
        for (auto it = std::sregex_iterator(chunk.begin(), chunk.end(), literal);
             it != std::sregex_iterator(); ++it) {
            accepted.insert((*it)[1].str());
        }
        if (accepted.empty()) continue;

        const size_t line_start = usage.find("--" + flag);
        ASSERT_NE(line_start, std::string::npos) << flag;
        const std::string line = usage.substr(line_start, usage.find('\n', line_start) - line_start);

        for (const std::string& value : accepted) {
            EXPECT_NE(line.find(value), std::string::npos)
                << "--" << flag << " accepts '" << value << "' and --help does not mention it: "
                << line;
            ++checked;
        }
    }
    EXPECT_GT(checked, 0u) << "no enum flag was checked, so this test proves nothing";
}

// The man page tells every host the package is installed on that the full flag set lives in
// `cli.md`. It has to be true there, not just true when someone last looked: `--help` listed six of
// forty, the man page pointed here for the rest, and this file had twenty-one - so the artefact
// that promised completeness was the incomplete one, and the promise is printed on the host.
TEST(CliConfigStatic, EveryKnownFlagIsInTheCliReference) {
    const std::string reference = read_source("docs/cli.md");
    ASSERT_FALSE(reference.empty()) << "cannot read docs/cli.md, which the man page points at";

    // The row, not the string. The first version searched the whole file, and its mutation - a row
    // deleted from the table - **passed**, because the same flag is named in a paragraph a few
    // lines above. A flag mentioned in prose and absent from the reference is exactly the gap this
    // test is for, so it looks for the table row: `| `--flag` |`.
    std::vector<std::string> missing;
    for (const std::string& flag : ob::known_flags()) {
        if (reference.find("| `--" + flag + "` |") == std::string::npos) missing.push_back(flag);
    }
    EXPECT_TRUE(missing.empty())
        << missing.size() << " flag(s) the parser accepts are absent from docs/cli.md, which "
        << "packaging/ob_tcp_server.1 names as the full set: "
        << [&missing] {
               std::string joined;
               for (const auto& flag : missing) joined += "--" + flag + " ";
               return joined;
           }();
}

// ── #102: how an entry point refuses to start ────────────────────────────────────────────────────

TEST(CliConfig, EveryEntryPointRefusesToStartRatherThanAborting) {
    // Static, over `tools/`, and it enumerates the directory rather than naming the two files it
    // knows about - a list written by hand is not evidence about the code, and the whole reason this
    // test exists is that fixing one of two entry points is not fixing anything.
    //
    // What it forbids: an `int main` that lets an exception reach the default terminate handler.
    // `TcpServer::run()` throws for eleven startup conditions and `Engine::open()` throws when it
    // cannot open the WAL, and until #102 both left through SIGABRT - which a supervisor reads as a
    // crash and may write a core file for, over a taken port or an unwritable directory.
    //
    // Deliberately a shape test. The behavioural half lives in
    // `tests/integration/test_startup_refusal.py`, which pins the exit code and the message for two
    // separate throw sites; this one pins that a *third* entry point cannot be added without one.
    const std::filesystem::path tools = std::filesystem::path(OB_SOURCE_DIR) / "tools";
    ASSERT_TRUE(std::filesystem::is_directory(tools)) << tools.string();

    std::vector<std::string> checked;
    std::vector<std::string> offenders;
    for (const auto& entry : std::filesystem::directory_iterator(tools)) {
        if (entry.path().extension() != ".cpp") continue;
        std::ifstream in(entry.path());
        const std::string src((std::istreambuf_iterator<char>(in)),
                              std::istreambuf_iterator<char>());
        if (src.find("int main(") == std::string::npos) continue;
        checked.push_back(entry.path().filename().string());
        if (src.find("catch (const std::exception&") == std::string::npos) {
            offenders.push_back(entry.path().filename().string());
        }
    }

    // The pair that stops this passing by finding nothing: if the enumeration breaks, or the tools
    // move, "no offenders" is what an empty list produces too.
    EXPECT_GE(checked.size(), 2u)
        << "expected at least ob_tcp_server.cpp and ob_cli.cpp to have an entry point; found "
        << checked.size() << ", so this test is not looking at what it thinks it is";

    std::string joined;
    for (const auto& name : offenders) joined += name + " ";
    EXPECT_TRUE(offenders.empty())
        << "these entry points let a startup exception reach the default terminate handler, so a "
        << "configuration mistake exits by SIGABRT instead of a message and 1: " << joined;
}
