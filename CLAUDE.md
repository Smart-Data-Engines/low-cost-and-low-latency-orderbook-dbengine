# orderbook-dbengine — working notes for AI assistants

Context for anyone (human or AI) working on this repository. Read this before touching the code.

## What this is

A C++20 database for Level 2 order books. It logs updates in a WAL, keeps recent rows
in memory and seals them into columnar segments. For measured latency, throughput and
storage costs, see the hardware and workloads in [README.md](README.md) and the
[roadmap](docs/roadmap.md).

Run the engine and its tests directly on the host. This includes a native etcd process
for tests that need a coordinator.

## Non-negotiable rules

1. **`ctest -j1`. Always sequential.** Network tests (replication, failover, multi-master) bind fixed
   ports and fail under parallel execution. This is a correctness requirement, not a preference.
2. **Benchmark in Release.** Compare builds on the same hardware under the same load.
   Report the machine, build, workload and range of results with each measurement.
3. **Every new function gets logging.** No exceptions. See "Logging" below.
4. **Build must be warning-free.** `-Wall -Wextra -Werror` is on, so a warning is a build failure.
5. **When debugging: add logs first, analyse second.** Guessing wastes time on this codebase.

## Build and test

```bash
# Debug
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j$(nproc)

# Release (benchmarks, production)
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j$(nproc)

# Tests — counts and measured runtimes are in docs/roadmap.md
ctest --test-dir build --output-on-failure -j1
```

Use CMake 3.20 or newer with GCC 12+ or Clang 15+. On Ubuntu install `liblz4-dev`,
`libzstd-dev`, `libcurl4-openssl-dev` and `libssl-dev`. A fresh configuration downloads
GoogleTest, Google Benchmark, RapidCheck and nlohmann/json through `FetchContent`.

Tests that touch coordination need a native `etcd` on PATH (or `OB_ETCD_BINARY`). Installation
instructions are in [tests/integration/README.md](tests/integration/README.md) and
[docs/cli.md](docs/cli.md).

[tests/CMakeLists.txt](tests/CMakeLists.txt) sets the usual RapidCheck budget to
`RC_PARAMS=max_success=25`. Twelve multi-master and sharding targets request 100 cases.
Check the target's `gtest_discover_tests` call when reproducing a failure.

Fuzzing is opt-in, separate from CTest, and needs Clang: `-DOB_BUILD_FUZZERS=ON -DOB_ENABLE_ASAN=ON`
builds three libFuzzer harnesses over the parsers that read untrusted bytes. The build refuses GCC
and refuses to run without ASan, so an incomplete request fails at configure time.
[fuzz/README.md](fuzz/README.md) has the commands, the corpus layout and the measured limits.

## Architecture

`Engine` (`src/engine.cpp`) coordinates the WAL, in-memory buffers, columnar store
and replication. See [the component map](docs/architecture.md), the
[wire protocol](docs/protocol.md) and the [server flags](docs/cli.md).

`MultiMasterManager` (`src/multi_master.cpp`) uses a peer's version vector to find
missing records. Its event loop reads the WAL in rounds bounded by
`--mm-max-catchup-bytes` (8 MiB by default). A separate limit protects the send queue.
The node disconnects a peer whose queue exceeds `--mm-max-peer-send-buffer` (64 MiB by
default). See `MultiMasterConfig` in `include/orderbook/multi_master.hpp`.

Peer discovery pipeline, worth memorising because breaking any link fails silently:
`etcd → PeerRegistry::start_watch() → handle_topology_change() → connect_to_peer() → send_handshake()`

## Coding conventions

- C++20, namespace `ob::`, headers in `include/orderbook/`, sources in `src/`, tests in `tests/`
- Code and comments in English
- One test file per component; property-based tests where the invariant is worth stating
- GCC quirk: `auto wr = ::write(...); (void)wr;` — not `(void)::write(...)`
- Never name a local `rc`: it shadows the RapidCheck namespace and the resulting error is unreadable
- Aggregate initialisation: list every field (`-Wmissing-field-initializers`)
- Value-init `Type var{}` rather than `memset`
- Writes append rows. TTL retention can remove old rows. After a shard move,
  `ADOPT … ABANDON` uses `Engine::drop_symbol()` to discard the former owner's copy (#196).

## Logging

The default level is **INFO** (`TcpServerConfig::log_level{"INFO"}`); `--log-level DEBUG`
raises it. Do not economise on logs — but read the default from the header rather than from a
document about it: this line said DEBUG for months, and it is what made a log-volume estimate
wrong by an order of magnitude while chasing pitfall 91.

| Level | Use for |
|-------|---------|
| `OB_LOG_INFO` | lifecycle: start/stop, connections, role transitions, handshake, catch-up |
| `OB_LOG_DEBUG` | detail: parsing, processing, internal state |
| `OB_LOG_WARN` | timeouts, retries, backpressure, unexpected states |
| `OB_LOG_ERROR` | data loss, corruption, protocol errors |

The component string must be specific (`"mm"`, `"engine"`, `"repl_client"`, `"failover"`,
`"peer_registry"`, `"shard_router"`, `"tcp_server"`), and every line must carry context: fd, node_id,
peer_id, epoch, addresses, sizes. Rule of thumb: if it can go wrong, it must be logged.

## Known pitfalls

Search [PITFALLS.md](PITFALLS.md) by component or number before debugging. Append new
findings there with the next unused number. Keep existing numbers stable so that links
from commit messages, test comments and the roadmap still identify the same issue.

## Current state and open problems

Read the `Open:` line in [docs/roadmap.md](docs/roadmap.md) for outstanding work.
Roadmap numbers are permanent. Give a new item the next unused number and run
`python3 scripts/check_roadmap.py`. The test-suite table there cites one CI run for
both counts and runtimes. Refresh both together with `scripts/test_table.py`.

The default `boost` profile sizes the event loops and scan pool to the machine (#151, #249).
Use `ob_tcp_server --print-config` to see effective values and their origins.
[docs/cli.md](docs/cli.md) covers overrides and the `eco` profile.

**Fifteen checks are required** by the checked-in [master ruleset](.github/rulesets/master.json).
Run `python3 .github/rulesets/check_contexts.py` when changing the CI jobs or the ruleset.
The integration suite also runs under ThreadSanitizer. Unexpected skips fail the job.
The coverage job enforces a **58% line coverage floor** and checks that instrumentation
reaches the libraries. Run `python3 scripts/check_coverage_claim.py` after updating
coverage figures.

## Before you call a change done

1. Build clean, no warnings
2. `ctest -j1` green
3. New behaviour covered by a test; new server functionality also covered in `tests/integration/`
4. Logging added
5. Hot-path changes (WAL, SoA, columnar, codec, aggregation, query engine, engine facade): run
   `bench_engine` in Release and compare against the previous run **on the same machine**
6. Conventional commit message, in English
