# CrustaceanDB

A Rust rewrite of [FoundationDB](https://github.com/apple/foundationdb) 7.3.63, a distributed, transactional key-value store. The goal is full parity: same protocol, same files, same behaviour.

> **Not ready for production.** Storage, data distribution and the cluster controller are on trial, and the checks of the current version are not finished. See [TODO.md](TODO.md).

## How it works

There are two tracks that share the same logic:

- **Inside the original server.** Rust parts replace C++ parts one by one (`crates/simulation`). FoundationDB's deterministic simulator runs the same seed with and without them and compares every event.
- **Programs without C++** (`crates/native_*`). They speak the original's protocol, so they can run next to original processes or as a cluster of their own.

## State

| Part | State |
|---|---|
| C library (`libfdb_c`), `fdbcli`, `fdbmonitor` | works |
| Backup, restore, DR (`fdbbackup`, `fdbrestore`, `fdbdr`, agents) | works |
| Proxies, resolver, sequencer, log, ratekeeper, coordinator, blob roles | works |
| Storage server, data distributor, cluster controller | on trial, each needs an `--unproven-...` option |
| SQLite and RocksDB engines | stay C++; the programs without C++ use Redwood |

Our programs obey 680 of FoundationDB's 1,486 settings (`--knob_...`) and report the ones they ignore.

## Quick start

Needs a recent stable Rust; tested on macOS (Apple silicon) only.

```sh
cargo build --release -p crustacean-native-worker -p crustacean-native-console
export BIN=$PWD/target/release
```

A cluster of only our programs, one process per role:

```sh
mkdir -p demo/logs && cd demo
echo "demo:demo@127.0.0.1:4600" > fdb.cluster
port=4600
for class in coordinator cluster_controller master commit_proxy grv_proxy \
             resolution ratekeeper data_distributor log storage; do
  $BIN/crustacean-worker -p 127.0.0.1:$port -C fdb.cluster -d data-$port -L logs -c $class \
    --elsewhere unset,stateless,log,storage,data_distributor --locality-zoneid z$port \
    --unproven-storage redwood --unproven-distributor move --unproven-controller elections \
    > $port.txt 2>&1 &
  port=$((port + 1))
done
```

Create the database and use it. Name both engines: the log supports only `ssd-redwood-1`.

```sh
$BIN/fdbcli -C fdb.cluster --exec "configure new single storage_engine=ssd-redwood-1 \
  log_engine=ssd-redwood-1 commit_proxies=1 grv_proxies=1 resolvers=1 logs=1"
$BIN/fdbcli -C fdb.cluster --exec "writemode on; set hello world; get hello"
$BIN/fdbcli -C fdb.cluster --exec status
```

`kill $(jobs -p)` stops it.

To use the C library in an existing application, build `crustacean-fdb-c` and load `libfdb_c` from `target/release` in place of the original. Update servers before clients.

## Layout

| Path | Content |
|---|---|
| `crates/core`, `runtime`, `reactor`, `wire`, `transport`, `tls` | basics: types, event loop, protocol, network |
| `crates/commit_proxy`, `resolver`, `log`, `storage_server`, `shard_movement`, ... | the logic of each role, without input and output |
| `crates/redwood_tree`, `redwood_pager`, `storage` | storage engines |
| `crates/native_*` | the programs without C++ |
| `crates/fdb_c` | the C library |
| `crates/knobs` | all settings of the original in one table |
| `crates/simulation`, `tests/simulation` | the bridge into the original server and its simulator |
| `tests/upstream` | the original's client test suites, run with our library |

The root program (`cargo run`) is an early standalone prototype, not the port.

## Tests

```sh
cargo test --workspace
```

Cluster tests start real clusters and compare with original programs, so they need an `fdbserver` and `fdbcli` of 7.3.63. Some run for up to 25 minutes and write several GB.

```sh
export CRUSTACEAN_REFERENCE_SERVER=/path/to/fdbserver CRUSTACEAN_REFERENCE_CONSOLE=/path/to/fdbcli
cargo test -p crustacean-native-worker --test worker -- --ignored --test-threads 1
```

The simulator comparison needs a source checkout of FoundationDB 7.3.63 and its build tools: `tests/simulation/build.py`, then `tests/simulation/run.py` (`--help` lists the options).

## More

- [TODO.md](TODO.md): what is left, and what to know before an upgrade
- [ORIGINAL_BUGS.md](ORIGINAL_BUGS.md): 80 bugs of the original found on the way; ours copies many of them until parity is reached
- [AGENTS.md](AGENTS.md): rules for the code
