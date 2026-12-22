# Upgrading a cluster without stopping it

A node of this version and a node of the previous one are run side by side in
`tests/integration/test_mixed_versions.py` - on each other's data directories, as a primary and a
replica each way, through a failover, in one mesh, and with this version's clients against the
previous server. The matrix below is what that module measured; its last test fails when a
scenario has no row here, or a row names no scenario (#56).

**The previous version** is the revision `scripts/previous_version.txt` names. The CI integration
jobs build its server beside this tree's and hand it to the module as `OB_PREVIOUS_SERVER_BINARY`;
on a developer's machine the module skips without it, and in CI it fails, since a skip there would
read as a pass. The file moves to the previous release's revision at each release.

`ob_tcp_server --version` says which build a binary is, without starting it; `STATUS` and
`ob_build_info` say it of a running node ("Which build is running" in `docs/operations.md`).

## Exchange names before an upgrade

Check the venue identifiers in your feed configuration and historical source data before
upgrading any writer or reader (#169). A symbol such as `BRK.B` is valid. An exchange
name containing a dot is refused. The last dot in `symbol.exchange` separates the two
names in the book, sequence counter and persisted version vectors.

Older nodes accepted both `A.B` on `EX` and `A` on `B.EX`. Both wrote to `A.B.EX`.
An upgrade cannot split that history. A segment can carry only the first pair's name even
when it contains rows from both feeds. A successful open does not rule this out.

If any source used dotted exchange names, stop those writes and preserve the original
data. Choose distinct, dot-free exchange names and use the same mapping on every writer,
reader and peer. Rebuild affected instruments from an authoritative feed in a separate
directory and verify prices, quantities and sequence continuity before switching over.
Renaming directories cannot recover the original pairs.

A node refuses to open a segment or a replayed update that still identifies a dotted
exchange. An incoming snapshot with such metadata is refused before replacing the store.
A replica stops at such an update without acknowledging it. Check the upstream feed and
data before retrying. The on-disk formats are unchanged.

## The matrix

The previous version here is **v0.1.0** (`555ad74`, the first release, 12 October 2026), against
this tree. Until that release it was `c610b72`, master on 28 September 2026: that matrix, with the
rows that measured a previous version without format 3, `CAUGHT_UP` and backups, is in this file's
history.

| Scenario | Result | Test |
|---|---|---|
| A data directory the previous version wrote - segments, and rows only in the WAL after a kill - opened by this one | every row once; writes go on, numbered after them | `test_an_upgrade_in_place_keeps_every_row_once` |
| A data directory this version wrote in segment format 2 (`segment-format = 2`), opened by the previous one | every row once (the other permitted answer is a refusal to start; a start with part of the rows is the failure) | `test_a_downgrade_keeps_every_row_once_or_refuses_to_start` |
| A data directory this version wrote in segment format 3, the default, opened by the previous one | every row once, and every row once again when this version starts on it after: v0.1.0 reads format 3 | `test_a_downgrade_after_format_3_keeps_every_row_once` |
| A data directory this version wrote in segment format 4 (`segment-format = 4`, #250), opened by the previous one | a start without the rows of every format-4 segment - the failure above, which is why format 4 is not the default: the previous version says `unsupported format_version=4` and removes nothing, and this version, started on the directory again, holds every row once | `test_a_downgrade_after_format_4_leaves_its_segments_out_and_removes_nothing` |
| A primary of the previous version, a replica of this one | the replica holds every row, and no joining record once its catch-up has ended: v0.1.0 says when a catch-up ends (`CAUGHT_UP`, #215) | `test_a_primary_of_the_previous_version_replicates_to_this_one` |
| A primary of this version, a replica of the previous one | the replica holds every row, and no joining record once its catch-up has ended | `test_a_primary_of_this_version_replicates_to_the_previous_one` |
| A failover from a previous-version primary to this version's replica, under etcd | no acknowledged write lost; writes go on at the new primary - the replica, its catch-up ended, holds no joining record and stands (#215) | `test_a_failover_from_the_previous_primary_to_this_versions_replica_loses_no_write` |
| A planned `FAILOVER` from a previous-version primary to this version's replica | it completes: no acknowledged write lost, writes go on at the new primary, the outgoing node is a replica | `test_a_handover_from_the_previous_primary_to_this_versions_replica_loses_no_write` |
| A planned `FAILOVER` from this version's primary to a previous-version replica | it completes: no acknowledged write lost, writes go on at the new primary, the outgoing node is a replica - the previous version reads this one's intent | `test_a_handover_from_this_versions_primary_to_the_previous_replica_loses_no_write` |
| A two-node mesh, one node of each version | both hold every row either wrote | `test_a_mesh_of_both_versions_converges` |
| This version's Python client and `ob_backup` against the previous server | writes and queries work; `capabilities:` has `backup`, and this version's `ob_backup` takes a backup from it | `test_this_versions_clients_work_against_the_previous_server` |

What the matrix does not say: anything about a version older than the previous one, and anything
this module does not run - a sharded cluster, TLS, authentication. Those are upgraded by the same
procedure and have not been measured across versions.

## The procedure

**A primary with replicas.**

1. One replica at a time: stop it, replace the binary, start it. It resumes from its position -
   `primary serves stream ..., the one our position belongs to - resuming from ...` in its log - and
   catches up. Check `STATUS` (its `replication:` line) before the next.
2. Move the primary role to an upgraded replica: `FAILOVER <node-id>`, or stop the primary and let
   the election choose (`docs/cli.md`, "High Availability").
3. Replace the old primary's binary and start it: it comes back as a replica of the new primary.
   Its data directory is a different WAL's from the new primary's point of view, so it re-syncs
   (`a different WAL at the same address`); a replica of a primary that once bootstrapped from a
   snapshot re-syncs from a snapshot since #197.

Replicas first, because a replica of the new version follows a primary of the previous one, and
because a failover then lands on an upgraded node.

**A multi-master mesh.** One node at a time: stop, replace, start, and wait for it to converge -
`MM_PEERS` shows every peer connected and the lag back to its usual level - before the next.

**A sharded cluster.** Each shard as a primary with replicas, one shard at a time. The shard map in
etcd is not versioned by the engine.

**Going back.** The same order, reversed. A data directory this version wrote in segment format 2
or 3, the default, opens in the previous one (the matrix). One it wrote in format 4 does not whole:
the previous version leaves out the rows of every format-4 segment, and nothing converts them back.
So a node that has to keep the way back stays on format 3 until the previous version reads format 4
("Segment formats 3 and 4" in `docs/operations.md`). The sections of `docs/operations.md` named for
a particular change say where an older build than the previous one reads a newer directory
differently ("Going back to a build before part 2b of #165", "Downgrading a mesh node across #189",
and format 3 for a build before v0.1.0).

## Write order in old segments

Newly sealed segments have a local `write_order` in `meta.json` (#279). Files without
that field retain their previous relative order by start, end and directory name.
Readers visit those files before ranked files. The original write order of historical
ties cannot in general be recovered from files that never recorded it.

An older binary ignores the field and may create unranked files during a rollback,
including a compaction of ranked inputs. The reader recognizes the older merge by
the identity fields available to its writer. If exact tie order matters, keep a
verified backup before switching versions and avoid writing or compacting with the
older binary. Reopening the newer build cannot restore ordering information lost
during such a downgrade.

## Listeners after v0.1.0

A port on every interface listens on IPv6 as well as IPv4 in this version: `::`, both families on one
socket, where v0.1.0 listened on `0.0.0.0` (#236). Since #256 a port is on every interface with `*` in
its bind flag, or with no bind flag and its surface's secret; with neither it is on `127.0.0.1` (the
next section). A host whose firewall covers IPv4 alone -
iptables rules and no ip6tables ones, say - exposes such a port on IPv6 once the node is upgraded.
Either extend the firewall to IPv6 first, or keep the port where it was with `0.0.0.0` in its bind
flag: `bind`, `replication-bind`, `mm-bind`, `metrics-bind`. Clients, replicas and peers that reach a
node over IPv4 notice nothing.

## Listeners with no secret, from #256

A port whose surface has no secret listens on `127.0.0.1` unless its bind flag names an address: the
client port without `auth-secret-file` and `bind`, the replication and multi-master ports without
`cluster-secret-file` and `replication-bind` / `mm-bind`. Before, such a port listened on every
interface - which is what the package's configuration, with no secret in it, did. Two kinds of
deployment notice:

- **A node with no authentication serving clients on other hosts.** Its clients are refused after the
  upgrade. Give it `auth-secret-file` (recommended), or `bind = *` to listen on every interface as it
  did, or `bind` with one address.
- **A cluster across hosts with a coordinator and no secrets.** A node announced through the
  coordinator at a host other than loopback, whose client port or node link would listen on
  `127.0.0.1` by this rule, does not start, and says which flag to give: the surface's secret file
  (recommended), or its bind flag.
- **A primary with replicas on other hosts, no coordinator and no cluster secret.** The primary
  starts - nothing tells it where its replicas are - and its log says replicas on other hosts cannot
  connect; the replicas are refused their connection. Give the primary `cluster-secret-file`
  (recommended, and the replicas the same file), or `replication-bind`.

`ob_tcp_server --print-config` shows where each listener will listen and why, before anything starts.

## When a change breaks a row

A change to what a node writes or sends that makes a row fail here is not merged by relaxing the
test: the row changes, with what now happens and why, and the procedure above says what an operator
does about it - which is the upgrade note of that release.
