# What is left

State of 29 December 2026. The goal is parity with FoundationDB 7.3.63; its bugs are kept on purpose until then and listed in [ORIGINAL_BUGS.md](ORIGINAL_BUGS.md).

There are two tracks:

- **Inside the original server:** Rust parts called from C++. They are compared with the original in its own deterministic simulator.
- **Programs without any C++:** `crates/native_*`. They run next to original processes, or as a cluster of their own.

Paths without a leading `crates/` are places in the original source.

## Overview

| Part (without C++) | State |
|---|---|
| Client, C library, `fdbcli` | works; gaps in section 6 |
| Backup, restore, DR, `fdbconvert`, `fdbdecode` | works; gaps in section 7 |
| Commit proxy, GRV proxy, resolver, sequencer, log, log router, ratekeeper, coordinator, consistency scan, backup worker, blob worker, blob manager, blob migrator, encrypt key proxy, parallel restore | works |
| Storage server | **on trial**: needs `--unproven-storage redwood` |
| Data distributor | **on trial**: needs `--unproven-distributor move` |
| Cluster controller | **on trial**: needs `--unproven-controller elections`; a cluster of only our programs runs |
| SQLite and RocksDB adapters | stay C++ (decided) |
| Data and clusters older than 6.3 | not wanted (decided) |

## Before you upgrade

Update servers before clients. The C library now returns automatic idempotency ids (option 505), as the original does. A commit proxy of ours that is older than the version of 29 December, evening, stops the database for good when a client does that.

## 1. First

1. **Finish the checks of this version.** They were stopped halfway:
   - Cluster tests (`crates/native_worker/tests`, `--ignored`): 36 of 204 ran, all passed. `moves`, `move_kills`, `storage_moves` and `move_speed` (5 to 25 minutes each) did not run at all.
   - The full workspace check (all crate tests and clippy), the 368 C++ unit tests in the simulator and the original's C suites with the new library were not finished. The parts had passed most of them before they were merged.
   - Simulator: 15 of 17 pairs are identical to the original. Two part:
     - `fast/ChangeFeeds.toml`, seed 9955, buggify on, at event 18236. Not noise, and not new: versions from earlier on 29 December part at the same event. Cause unknown.
     - `slow/SwizzledDdBalance.toml`, seed 9953, buggify on, at event 104317. Not examined; it may be RocksDB, which depends on real time.
   - Passed on this version: two clusters of only our programs with 14 kills (3,075 commits, none lost), and 23 of 23 comparisons of client settings.
2. **Standstill of the original's checker** (`crates/native_worker/tests/storage_moves.rs`, `kills_while_shards_move_to_a_native_server_lose_nothing`): the original's consistency check stopped writing 2 s after its start while it compared an original and our storage server. No row was lost, no crash was reported. Probably the checker hung while writing its log to a busy disk; `tests/examiner` allows for that now, `tests/check/mod.rs:137` does not yet and also reads only the first log file. Stages 3 to 5 of both `kills_while_*` tests are therefore unproven for this version.
3. **Long commits of the storage server:** a commit of 124 MB took more than two minutes on a busy disk, because pages were written one by one. The merged version writes whole runs of pages at once; measure it again against the original.
4. **Long kill campaign and speed comparison** with a cluster of only our programs, on a quiet machine.

## 2. Storage server (on trial)

- Encryption at rest: written on its own branch, not merged. The test with tenants (`domain_aware`) never passed.
- Audits: answered with `not_implemented` (`fdbserver/storageserver.actor.cpp:4990`, `5409`, `13602`).
- Checkpoints: answered with `unsupported_operation` (`2732`, `2773`, `2802`, `2861`, `11573`).
- Moving shards as files: refused (`8892`, `8985`, `9063`, `9254`, `9591`).
- Testing storage servers (TSS): refused at recruitment (`1210`, `1230`, `13839`).
- Taking a shard that is being restored from blobs: refused (`7438`, `8329`, `8411`).
- Memory engine (`--unproven-storage memory`): never run in a real cluster.
- Not tested: a remote region, long runs, large data, tenants in a real cluster.
- Settings: many fixed numbers are left (`crates/native_worker/src/storage`, for example `rounds.rs`).
- Encryption, audits and testing servers therefore need original storage servers for now.

## 3. Cluster controller (on trial)

Known faults:

- After being suspended, a controller sometimes steps down late: 1.56 s in 1 of 20 rounds, the original at most 0.12 s. It cannot commit in that time. A repeated request waits up to 1 s when its receiver was marked as failed (`crates/native_network/src/insistence.rs`, `insist`). The test `a_controller_that_wakes_up_steps_back_as_fast_as_an_original_one` in `tests/controller.rs` is red because of it.
- **A database with regions, backup workers or encryption at rest becomes unavailable under our controller:** the recovery waits for good, and only the trace says why (`ConfigurationNotLed`). An original controller has to take over; nothing is damaged (`controller/yard.rs`, `controller/translation.rs`).

Missing:

- Regions, satellites, remote logs, and the choice of the data center (the decisions are ported: `crates/cluster_controller/src/precedence.rs`, `lag.rs`, `failover.rs`).
- Backup workers (`garrison.rs`), forced recovery (`rescue.rs`; today the console waits), audits (`audit.rs`; refuse a zero id in `cancel`, see B22).
- Reports about slow neighbours, metacluster figures, the event `ClusterControllerMetrics`.
- Status: blob granules, incompatible connections, lag between data centers.
- Only processes of class `cluster_controller` stand for election.

Written, but never tried in a cluster (`--unproven-controller everything`): encryption at rest, and recruiting the encrypt key proxy, blob manager, blob migrator and blob workers.

Active, but not tried enough: moving the sequencer to a better place under load, the time keeper (nobody has read its stamps back), the cluster id, latency bands and global configuration, recruiting storage servers with excluded zones, and the status fields for wiggle, maintenance, tenants, locked databases and degraded processes.

Not tested at all: Linux, TLS between controller and processes, a real loss of power, changing a running cluster from the original controller to ours and back under load.

## 4. Data distributor, ratekeeper, GRV proxy, logs

Before `--unproven-distributor` can go:

1. The kill campaigns and all tests once on the merged version (`CRUSTACEAN_ROUNDS=30`, `tests/move_kills.rs`). Before the settings were read from the table, 30 rounds with 773,409 commits lost nothing.
2. Measure the speed (`tests/move_speed.rs`, release build, load below 4). The original moved 68.9 MB/s.
3. Over TLS ours emptied a server more slowly in two cases (107 s against 30 s, 186 s against 127 s); not explained.
4. Longer than an hour, more than 4 storage servers, more than 5,400 shards.

Open:

- Two equal `priority_...` settings end our distributor each time it is recruited; the original accepts them (`crates/native_worker/src/distributor/orders.rs`).
- Hiring starts again at once; the original first waits 5 s for further reasons (`fdbserver/DDTeamCollection.actor.cpp:4291`).
- Balancing by the length of storage queues (off by default) was never switched on in a cluster.
- Sharded RocksDB and physical shards are refused (off by default).
- With our storage servers, not tried: wiggle, two regions, a further copy of a range, a change of the engine.
- Logs: only the engine `ssd-redwood-1`; no streams, no histograms, no encrypted pages. Values up to 20 KB with 32 clients were 17 % slower than with the original; not explained.
- `tests/ratekeeper.rs`, `a_long_queue_slows_writers_down_alike`, needs an idle machine.

## 5. Encryption and blobs

- Authenticated encryption for every role (`ENCRYPT_HEADER_AUTH_TOKEN_ENABLED`, `ENCRYPT_HEADER_AUTH_TOKEN_ALGO`, off by default): not obeyed, and reported as such (`fdbclient/BlobCipher.cpp:962`, `1916`; `fdbclient/include/fdbclient/CommitTransaction.h:467`, `559`; `fdbserver/ApplyMetadataMutation.cpp:96`, `116`; `fdbserver/CommitProxyServer.actor.cpp:1009`; `fdbserver/VersionedBTree.actor.cpp:5168`).
- `ENABLE_ENCRYPTION_CPU_TIME_LOGGING` (off by default): not obeyed.
- Granules compressed with zstd are neither written nor read; needs a decision about a C dependency (`flow/CompressionUtils.cpp:28`, `70`).
- The test `granules_are_split_merged_checked_and_purged_alike` in `crates/native_worker/tests/blob_manager.rs` is unsteady, also with original programs only.

## 6. Client, C library, `fdbcli`

- Regular events in the client's trace file: `ProcessMetrics`, `MemoryMetrics`, `NetworkMetrics`, `MachineMetrics` (`fdbclient/NativeAPI.actor.cpp:2328`), `ConnectToDatabase` and `DatabaseContextCreated` (`1575`, `2397`).
- Spans of single reads and commits for distributed tracing (`fdbclient/NativeAPI.actor.cpp:3604`, `6550` and about 14 more); the tracer `network_lossy` is accepted and sends nothing.
- Run loop profiling (option 71, Linux only in the original) is accepted without effect.
- `fdb_database_get_main_thread_busyness` reports no short spikes (`2650`); the debug id of option 406 is not sent with a watch (`3946`).
- `\xff\xff/tracing/transaction_id`, set after a sampled span parent, does not stop the span (`8972`).
- API versions 13 to 22 are refused.
- The causal check (database option 900) had nothing to check in any test: not proven.
- `fdbcli`: `--debug-tls`, `--build-flags`, `--use-future-protocol-version`.
- The original's 23 client configuration tests pass, but are not part of `tests/upstream` yet.

## 7. Backup programs, worker, other roles

- `--metrics-cluster`, `consistencycheckurgent` and the network test roles.
- Dynamic settings: `--config-path`, `setknob` and the configuration database (reported as ignored).
- Testing storage servers in the consistency check.
- The storage cache role is refused (experimental in the original).

## 8. Settings ("knobs")

`crates/knobs` holds all 1,486 settings of the original with their usual values. **680 of them are obeyed**; a setting without effect is reported when somebody sets it. Some of the rest belong to parts that stay C++, to the simulator or to old versions and need no work.

- Rule: read `crustacean_knobs::table::NAME` instead of writing a number. The test `crates/native_worker/tests/honoured.rs` keeps the list in `crates/native_worker/src/honoured.rs` honest.
- Still fixed: the worker itself (failure detection, health monitor, retries of recruitment), backup worker, consistency scan, storage server, about 40 numbers in the controller, 31 in the coordinators, 15 in the logs, 11 in Redwood, 4 in files.
- Distributor and GRV proxy: `tr_flag_*`, `dd_validate_*`, `debounce_recruiting_delay`, `global_config_*`, the logging intervals.
- Event log: `max_trace_field_length`, `max_trace_event_length`, `max_trace_lines`, `min_trace_severity`, `trace_flush_interval` and similar (`flow/Trace.cpp`; `crates/event_log`).
- Network: `cert_file_max_size`, the `hostname_resolve_*` family, `resolve_prefer_ipv4_addr`, `flow_tcp_nodelay`, `delay_jitter_*`.
- The coordinator program takes no `--knob_` options.
- No test in this repository changes network or load balancing settings on a running client.

## 9. C++ that is left in the in-place server

About 19,300 lines of the original's product code are still compiled in (counted on 29 December), 6,400 of them the storage engines that stay. The largest rest: `MultiVersionTransaction.actor.cpp` (1,769), `NativeAPI.actor.cpp` (1,682), `ServerKnobs.cpp` (1,099), `SystemData.cpp` (684), `ThreadSafeTransaction.cpp` (658), `VFSAsync.cpp` (508), `TagPartitionedLogSystem.actor.cpp` (456). The programs without C++ have their own version of these.

## 10. After parity

1. Fix the bugs in [ORIGINAL_BUGS.md](ORIGINAL_BUGS.md) that ours copies: first group A (data loss, wrong data, secrets), then group B (crashes and hangs).
2. Confirm by a test the entries there that were only found by reading.
3. Drop the `--unproven-*` switches.
