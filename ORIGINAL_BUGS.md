# Bugs of the original FoundationDB 7.3.63

Bugs of the original that turned up while it was being ported. As long as parity is the goal, most of them are **copied on purpose**, so that both programs behave the same. This is the list to work through once parity is established.

As of 29 December 2026 (evening): 80 bugs, 7 suspicions, and 6 flaws that only concern the simulator and the tests.

| Group | Bugs | Still to fix in ours |
|---|---|---|
| A. Data loss, wrong data, secrets | 9 | 5: A2, A3, A4, A5, A6 |
| B. Crashes and hangs | 22 | 7: B2, B12, B17, B18, B19, B20, B21 (and B8 to check) |
| C. Settings and commands with no effect or a wrong one | 30 | 28: all but C9 and C11 |
| D. Misleading output, leaks, dead code | 19 | 14: all but D7, D9, D10, D11, D16 |

About half of the entries (33) were only found by reading the code. They are marked, and should be confirmed by a test before anything is changed.

## How to read it

- **Original:** place in the source of FoundationDB 7.3.63, relative to its root.
- **Ours:** place in this repository, and what our code does today:
  - **copied**: ours has the bug too. This is the work that is left.
  - **different**: ours already does it right (or refuses with a message). Nothing to do, but the difference from the original is intended.
  - **not there**: this part does not exist in Rust.
- **Evidence:**
  - **measured**: seen with an original program.
  - **model**: reproduced by a test of our port, which follows the original step by step.
  - **read**: follows from the code, never provoked.
  - **suspected**: plausible, but not certain.

Line numbers of our code move. The names of the functions and tests are the better guide. Places marked "not merged" are on their way into this repository.

New finds go to the end of their group, so that the numbers stay the same.

## Before fixing anything

1. **Write a test that shows the bug first**, best against an original program. That turns "read" into "measured", or shows that the entry is wrong.
2. **Every fix ends the equality with the original in that place.** Comparison runs in the simulator will part there. Collect the fixes behind the parity milestone and mark the affected seeds.
3. **Entries marked "protocol"** change messages or stored data. They need a new protocol version, otherwise mixed clusters break.
4. **C6 has a trap:** fixing it alone would silently change the log engine of existing databases. Read the entry first.

Suggested order: B20 and B21 first (one ordinary call of a client stops servers), then A3, A4, A2, A5, A6, then B1, B2, then C1 to C4, C8 and C6.

---

## A. Data loss, wrong data, secrets

### A1. A log goes on with a damaged queue, acknowledges commits, and can never be opened again
- **Original:** `fdbserver/TLogServer.actor.cpp:3369`, `fdbserver/DiskQueue.actor.cpp:1374-1385`
- **Trigger:** the queue page where a restarted log has to begin reading is destroyed (bad disk, lost write, truncated file).
- **Effect:** the invalid page is taken for the end of the queue. The log opens "empty", writes on in the middle of an entry and acknowledges commits. At its next restart it fails an assertion and never opens again. With one log, these commits are lost.
- **Evidence:** measured, more than 1000 acknowledged commits (`crates/native_worker/tests/log_damage.rs`).
- **Ours:** different. `crates/storage/src/queue.rs` (`start_reading`) stops with `io_error` and tells the operator which file is damaged.
- **Fix:** after recovery, compare the end of the queue with the position the log's store needs; stop with `io_error` if the queue ends before it.

### A2. Damage in the middle of the queue is taken for its end, without a warning
- **Original:** `fdbserver/DiskQueue.actor.cpp:1374-1383`
- **Trigger:** one page in the middle of the queue is unreadable, all later pages are intact.
- **Effect:** with a single log, everything after that page is lost although it is on the disk and was acknowledged. The only trace is `DQRecInvalidPage` with severity 10, the same event as after a normal torn end. Several logs normally cover for each other (not tested).
- **Evidence:** measured (test "a page in the middle is zeroed").
- **Ours:** copied. `crates/storage/src/queue.rs:451-460`
- **Fix:** look at the pages behind the invalid one. If a valid page with a higher expected sequence follows, stop with `io_error`, or at least report severity 40.

### A3. Parallel restore: an atomic operation after a clear uses the key as the old value
- **Original:** `fdbserver/include/fdbserver/RestoreApplier.actor.h:145-166` and `188-193` (`hasBaseValue` is also true after a clear; the buffered "value" of a clear is the key itself)
- **Trigger:** a clear and a later atomic operation (`ADD`, `MAX`, `COMPARE_AND_CLEAR`, ...) on the same key within one version batch of the parallel ("fast") restore.
- **Effect:** wrong data in the restored database. The operation should see "no value" but calculates with the bytes of the key. The normal restore is not affected.
- **Evidence:** model (`a_change_after_a_clear_sees_the_key_as_upstream_does` in `crates/backup/tests/staging.rs`) and read.
- **Ours:** copied. `crates/backup/src/restore/staging.rs:83` (`Cleared(value) => Some(value)`)
- **Fix:** return no base value after a clear.

### A4. `fdbbackup start --encryption-key-file` accepts the key and writes an unencrypted backup
- **Original:** `fdbbackup/backup.actor.cpp:4193` opens the container with the key only to check the address; `submitBackup` at `4194` and `2013` never gets the key.
- **Trigger:** always for backups into a folder (`file://`). Backups to object storage (`blobstore://`) are encrypted, by luck: containers are cached by address (`fdbclient/BackupContainer.actor.cpp:263`), so the second opening without a key gets the first container with the key. For a folder the name of the backup is appended in between, so the address is a new one.
- **Effect:** the operator believes the backup is encrypted, but all files are plain text. There is no message.
- **Evidence:** measured.
- **Ours:** copied, including the cache (`crates/native_backup/src/storeroom.rs`, `lease`). `crates/backup/src/tool/assignment.rs` (`place`, `unlocked_place`)
- **Fix:** pass the key file on with the backup. Until then, refuse the option for `start` with a message.

### A5. Partitioned backups of an encrypted cluster are written in plain text
- **Original:** `fdbserver/BackupWorker.actor.cpp:80-85` (the message is replaced by its decrypted form before it is saved)
- **Trigger:** a cluster with encryption at rest, backup workers on, backup with `--partitioned-log-experimental`.
- **Effect:** user data that is encrypted everywhere in the cluster lies readable in the backup folder or bucket. There is no message. May be intended; it is not documented.
- **Evidence:** measured.
- **Ours:** copied. `crates/backup/src/upload.rs:168-175`, `crates/native_worker/src/backup_worker.rs`
- **Fix:** check the range on the decrypted copy, but save the encrypted message; or encrypt the files.

### A6. Listed backup addresses contain the secret, and contain it twice
- **Original:** `fdbclient/S3BlobStore.actor.cpp:376-384` (two blocks in a row append the secret)
- **Trigger:** `fdbbackup list` with credentials in the address.
- **Effect:** the output shows the secret. Used again, the address reads as key, secret and *security token*, so a real S3 service gets a wrong token.
- **Evidence:** read; the doubled secret is measured, the rejection by S3 is not.
- **Ours:** copied. `crates/web/src/blob/address.rs:209-218` (`told_credentials`)
- **Fix:** remove the first block, and show addresses without the secret.

### A7. macOS: `fdbcli snapshot` reports success and copies nothing
- **Original:** `fdbserver/FDBExecHelper.actor.cpp:236-248`: on macOS (and Windows) `spawnProcess` does not start any program and returns 0
- **Trigger:** `snapshot <program>` on servers that run on macOS.
- **Effect:** the console says "Snapshot command succeeded", every server reports success, but the snapshot program was never started. Whoever relies on it has no backup.
- **Evidence:** measured with the official 7.3.63 programs: zero calls of the program, exit code 0.
- **Ours:** different, the program is started on macOS too. `crates/native_worker/src/snapshots.rs`; in the C++ part a patch switches it on (`tests/simulation/patches/snapshot.patch`).
- **Fix:** start the program on macOS as on Linux, or refuse the command there.

### A8. Two backups with two key files in one agent: one of them cannot be restored
- **Original:** `flow/StreamCipher.cpp:30-54` and `fdbclient/BackupContainerFileSystem.actor.cpp:1144`: there is one key for the whole process. Every container that is opened with a key file writes its key into the same place, and each block is encrypted with whatever lies there at that moment.
- **Trigger:** one `backup_agent` works on two backups with different key files at the same time.
- **Effect:** files of one backup are encrypted with the key of the other. The backup is reported as complete; the restore with its own key fails.
- **Evidence:** measured: both backups complete, one of the two not restorable with its key. With our agent both are.
- **Ours:** different, the key belongs to the container. `crates/native_backup/src/lock.rs`
- **Fix:** keep the key in the container instead of a global.

### A9. A restore with a key file does not wait for the key
- **Original:** `fdbclient/BackupContainerFileSystem.actor.cpp:1491-1493`: the key file is read in the background; only `create()` waits for it (`encryptionSetupComplete`), reading files does not. Until the key has arrived, or if the file is missing or too short, a key of zeros is used.
- **Trigger:** `fdbrestore start --encryption-key-file` or `fdbbackup describe` with a key file on an encrypted backup in a folder.
- **Effect:** depends on timing. The first description writes `properties/` with the key of zeros, the next one reads them with the real key: "Backup Container info invalid". The damaged files stay in the backup, so later attempts fail too. A missing key file is not reported as such.
- **Evidence:** measured: 1 of 8 restores from a folder succeeded, 4 of 4 from object storage.
- **Ours:** different, every reading waits for the key, and a missing or short key file ends the command with its own error. `crates/native_backup/src/lock.rs`
- **Fix:** wait for `encryptionSetupComplete()` before every file. Helps at once: delete the folder `properties` in the backup.

---

## B. Crashes and hangs

### B1. One clear with equal begin and end stops every storage server that holds the key
- **Original:** `fdbserver/storageserver.actor.cpp:7032` (`ASSERT(m.param2 > m.param1)`)
- **Trigger:** a committed clear with begin equal to end. The official clients drop such a clear, no check was found in the commit proxy. So it takes a foreign or faulty client.
- **Effect:** crash of all replicas of the shard. Suspected: they crash again after every restart, because the clear is still in the log.
- **Evidence:** read, not tried on an original cluster.
- **Ours:** different, the clear is ignored. `crates/native_worker/src/storage/keeper.rs:195`
- **Fix:** ignore empty clears in the storage server and refuse the transaction in the commit proxy.

### B2. A negative chunk size makes a storage server loop for ever
- **Original:** `fdbserver/StorageMetrics.actor.cpp:522-547`; no check on the way from `bindings/c/fdb_c.cpp:1240`
- **Trigger:** `fdb_transaction_get_range_split_points` with a negative `chunk_size` on a shard with sampled keys.
- **Effect:** endless loop that never yields and collects split points in memory. The storage server hangs, and any client can cause it.
- **Evidence:** read, in both programs.
- **Ours:** copied. `crates/storage_server/src/sample.rs:208` (`split_points`)
- **Fix:** refuse sizes below 1 in the client and in the storage server.

### B3. A wrong value for a database option crashes the application later
- **Original:** `fdbclient/NativeAPI.actor.cpp:2095-2100`, `fdbclient/ReadYourWrites.actor.cpp:1550-1557`, `fdbclient/ThreadSafeTransaction.cpp:373-392`
- **Trigger:** `fdb_database_set_option` with a missing, too long or out-of-range value for one of the transaction defaults (405, 500 to 506, 700 to 702). The call itself returns 0.
- **Effect:** signal 11 when the next transaction is created. Only `transaction_timeout` without a value is ignored silently.
- **Evidence:** measured, 72 wrong combinations.
- **Ours:** different. `crates/native_database/src/transaction.rs` (`replay_options`): later calls return 2006.
- **Fix:** check the value when the option is set and return `invalid_option_value`.

### B4. A client with unusable TLS settings crashes at its first connection
- **Original:** `flow/Net2.actor.cpp:1346-1362` (errors are only traced), `flow/TLSConfig.actor.cpp:150`
- **Trigger:** a wrong key password or an unreadable verify string (`Check.Valid=2`, `CN=server,,O=Example`).
- **Effect:** signal 11 without a message.
- **Evidence:** measured, 4 of 4 cases. That the missing policy is the failing pointer is read.
- **Ours:** different, the problem is reported. `crates/tls/src/settings.rs`
- **Fix:** pass the error on, or refuse TLS connections while there is no policy.

### B5. `fdbcli` aborts when a TLS file is missing
- **Original:** `fdbcli/fdbcli.actor.cpp:2345`, called at `2485` outside every `try`
- **Trigger:** a certificate, key or CA file that cannot be read.
- **Effect:** abort with "uncaught exception of type Error", after a correct warning.
- **Evidence:** measured.
- **Ours:** different, same warning and exit code 1. `crates/tls/src/settings.rs:129`
- **Fix:** catch the error and return 1.

### B6. An escaped `|` in a TLS verify string loops for ever
- **Original:** `flow/TLSConfig.actor.cpp:508-517` (`start` is not moved past an escaped `|`)
- **Trigger:** any verify string that contains `\|`.
- **Effect:** the program hangs at its start with one full processor and no message.
- **Evidence:** read, the loop has no other way out.
- **Ours:** different. `crates/tls/src/rule.rs` (`pieces`)
- **Fix:** search on from the character after the escaped one.

### B7. The data distributor can hang its process when it is cancelled
- **Original:** `fdbserver/DDTeamCollection.actor.cpp:78-140` (the `catch` also swallows `actor_cancelled`)
- **Trigger:** the distributor ends while a server has an invalid locality and this check is running.
- **Effect:** a cancelled actor gets the same error at every wait, so the loop spins without ever yielding. The whole process hangs, with every role in it.
- **Evidence:** read.
- **Ours:** different, the check ends. `crates/shard_teams/src/steering.rs`
- **Fix:** pass `actor_cancelled` on.

### B8. A new database is never created when one candidate for the first storage servers keeps failing
- **Original:** `fdbserver/ClusterRecovery.actor.cpp:354-378`
- **Trigger:** `configure new` while a chosen process cannot start its store (bad disk, no permission).
- **Effect:** the same worker is asked for ever; free ones are never tried.
- **Evidence:** measured with an official cluster and a storage process of ours that refused.
- **Ours:** the native worker avoids it by answering `no_more_servers` (`crates/native_worker/src/storage/hiring.rs:136`). The loop in our own recovery (`crates/cluster_controller`) has not been checked.
- **Fix:** go on to the next candidate, or recruit again without the failed worker.

### B9. A log cannot be opened when a released page is gone
- **Original:** `fdbserver/DiskQueue.actor.cpp:1480-1520`, called at `1395`
- **Trigger:** the first page of the older queue file is destroyed while the last page still names a released position in it.
- **Effect:** assertion at every start. The message says "bug" where the cause is a damaged file.
- **Evidence:** measured.
- **Ours:** different, `io_error` and the event `DQRecReleasedPageMissing`. `crates/storage/src/queue.rs:411-418`
- **Fix:** throw `io_error` instead of asserting.

### B10. Reading spilled data after damage ends in an assertion
- **Original:** `fdbserver/TLogServer.actor.cpp:2047`
- **Trigger:** as in A1. The log's store refers to positions beyond the end that recovery found.
- **Effect:** the log crashes in the middle of a recovery, which starts over and meets it again.
- **Evidence:** measured once; the cause is read.
- **Ours:** different, the log ends with an error and a message. `crates/log/src/entry.rs:115`
- **Fix:** as A1, and answer the read with `io_error`.

### B11. A failed shared state keeps a client on the old cluster version for ever
- **Original:** `fdbclient/MultiVersionTransaction.actor.cpp:3436`, `2404`, `3387`
- **Trigger:** API version 710 or newer, an external client whose `fdb_database_create_shared_state` fails, then an upgrade of the cluster.
- **Effect:** the database never switches, all its transactions hang until the application restarts.
- **Evidence:** measured once for a failing call. That a call still running has the same effect is suspected.
- **Ours:** different. `crates/fdb_c/src/versions/sharing.rs` (`forget`, not merged)
- **Fix:** remove the entry first, release the state in a callback, and do not keep failed futures.

### B12. A storage cache stops reading the log after its first batch
- **Original:** `fdbserver/StorageCache.actor.cpp:1879-1880` (the lock is held in a `state` variable and never released before it is taken again)
- **Trigger:** every storage cache.
- **Effect:** the cache waits for its own lock and never sees another update. Together with C10 to C12, the feature does not work at all in 7.3.63.
- **Evidence:** read; the data version stays at its first value in the simulator (measured).
- **Ours:** copied. `crates/storage_server/src/cache/pulling.rs:88`. The native worker refuses the class `storage_cache`.
- **Fix:** release the lock at the end of each batch. Or remove the storage cache.

### B13. `fdbcli` crashes on `begin; reset; commit`
- **Original:** `fdbcli/fdbcli.actor.cpp:1534-1540` (without any operation it commits a transaction that was never created)
- **Trigger:** `commit` when nothing happened since `begin` or `reset`.
- **Effect:** signal 11, the session is lost.
- **Evidence:** measured; plain `begin; commit` takes the same way by reading.
- **Ours:** different, "Nothing to commit". `crates/console/src/session.rs:221`
- **Fix:** treat "no kind yet" like a normal transaction.

### B14. `fdbcli --status-from-json` always crashes
- **Original:** `fdbcli/fdbcli.actor.cpp:655-660`, `fdbcli/StatusCommand.actor.cpp:209` (asks the network, which does not exist yet)
- **Effect:** signal 11; the option cannot work.
- **Evidence:** measured.
- **Ours:** different, prints the report. `crates/native_console/src/program.rs` (`show_saved`)
- **Fix:** ask for connections only when there is a network.

### B15. `get_audit_status` with too few words reads beyond the end
- **Original:** `fdbcli/GetAuditStatusCommand.actor.cpp:175` allows two words, `194` reads the third; `224` reads the fourth without a check
- **Trigger:** `get_audit_status ha` or `get_audit_status ha phase`.
- **Effect:** undefined behaviour: a crash or a random answer.
- **Evidence:** read.
- **Ours:** different, prints the usage. `crates/console/src/commands/audits.rs`
- **Fix:** check the number of words for each form.

### B16. `fdbmonitor` reads `delete-envvars` from freed memory
- **Original:** `fdbmonitor/fdbmonitor.cpp:564-566` keeps a pointer into the configuration object, which is local to `load_conf` (`913`); used at every start of a process (`767`)
- **Trigger:** `delete-envvars` in the configuration, and a process that is started again later.
- **Effect:** undefined behaviour: wrong variables are removed, or a crash.
- **Evidence:** read.
- **Ours:** different, the text is owned. `crates/monitor/src/recipe.rs` (`manner`)
- **Fix:** keep a `std::string`.

### B17. `fdbdecode` fails on backups of encrypted clusters
- **Original:** `fdbbackup/FileDecoder.actor.cpp:790` (`map::at` for the key range of a snapshot file)
- **Trigger:** a backup whose snapshot does not list key ranges, as with an encrypted cluster.
- **Effect:** "An unknown error occurred", nothing is decoded, not even the logs.
- **Evidence:** measured (`map::at: key not found`).
- **Ours:** copied. `crates/backup/src/tool/files/inspecting.rs` (`admitted`)
- **Fix:** take files without a known range, or name them in a message.

### B18. Listing the classes of the configuration database never gets an answer (protocol)
- **Original:** `fdbclient/include/fdbclient/ConfigTransactionInterface.h:161-164` (`serialize` leaves out `reply`)
- **Trigger:** reading the range of configuration classes with the configuration database in use.
- **Effect:** the answer goes nowhere, so the read hangs.
- **Evidence:** measured, no answer within 25 seconds while all other requests answer at once. The cause is read.
- **Ours:** copied where the client is still C++. The client without C++ returns `unsupported_operation` (2108): `crates/native_database/src/configuring.rs`.
- **Fix:** serialise `reply`.

### B19. New storage servers are recruited with an uninitialised version
- **Original:** `fdbserver/include/fdbserver/WorkerInterface.actor.h:878` (`initialClusterVersion` has no value), `fdbserver/DDTeamCollection.actor.cpp:2600-2622` (every field is set except this one)
- **Trigger:** every storage server recruited after the database was created: a new process, the storage wiggle, a change of the engine.
- **Effect:** undefined behaviour. The request carries whatever was in memory. A negative value ends the new server's whole process by the assertion at `fdbserver/worker.actor.cpp:2962`. Suspected: a very large value makes reads on that server fail as too old.
- **Evidence:** measured that a negative value ends the process (four at once, sent by mistake). That the value is never set is read. In all our runs the original happened to find something harmless there.
- **Ours:** copied where the C++ sends the request (`tests/simulation/include/CrustaceanTeamCollection.h`, `hireStorage`). The distributor without C++ sends 0 (not merged).
- **Fix:** `Version initialClusterVersion = 0;`

### B20. One read of a mapped range can stop every copy of a shard
- **Original:** `fdbserver/storageserver.actor.cpp:6299` (`getMappedKeyValuesQ` builds the range for the tenant check before it compares begin and end), constructor in `fdbclient/include/fdbclient/FDBTypes.h:318`, `canReplyWith` in `storageserver.actor.cpp:137`
- **Trigger:** a mapped range read whose begin, after its offset is applied, lies behind its end. The public client library lets this through; it only filters a begin that is already behind the end as written.
- **Effect:** `inverted_range` is not an error a storage server may answer with, so the role ends. The client then asks the next replica and stops that one too. Both replicas were gone within one second, and plain reads of new clients failed for the three minutes that were watched. After a restart of all processes every row was there again.
- **Evidence:** measured with the official `libfdb_c` 7.3.63, one call of `fdb_transaction_get_mapped_range`.
- **Ours:** the C++ part has the same fault (`tests/simulation/include/CrustaceanStorageMappedReads.h`, `admitEnds`). The storage server without C++ answers with an empty range (not merged).
- **Fix:** compare begin and end first, and build the range only when begin is smaller.

### B21. A mapper that consists of `{...}` alone stops the storage servers
- **Original:** `fdbserver/storageserver.actor.cpp` (`quickGetKeyValues` calls `strinc` on the mapped key), `flow/flow.cpp:314` (`ASSERT(index >= 0)`)
- **Trigger:** a mapped range read with the mapper `("{...}")`. The mapped key is empty, and `strinc` refuses it.
- **Effect:** as in B20.
- **Evidence:** measured with the official `libfdb_c` 7.3.63: one call stopped both replicas. The way back was measured for B20 only.
- **Ours:** the C++ part calls the same `strinc`. The storage server without C++ answers `mapper_bad_range_decriptor` (not merged).
- **Fix:** refuse such a mapper with `mapper_bad_range_decriptor`.

### B22. One command of any client ends the cluster controller
- **Original:** `fdbserver/ClusterController.actor.cpp:2162` (assertion on the id in `handleTriggerAuditStorage`); the data distributor has the same assertion. Neither `fdbcli/AuditStorageCommand.actor.cpp` nor `cancelAuditStorage` checks the id.
- **Trigger:** `fdbcli --exec "audit_storage cancel ha 00000000000000000000000000000000"`. No option and no permission is needed.
- **Effect:** the controller ends with an internal error, a new one is elected, and the transaction system recovers (about one second without commits).
- **Evidence:** measured three times.
- **Ours:** different in the distributor, which refuses the request (`crates/native_worker/src/distributor/auditing.rs`, `handle`). The controller without C++ is not merged yet and has to refuse it as well.
- **Fix:** answer `cancel_audit_storage_failed` instead of an assertion, in both roles; refuse a zero id in `fdbcli`.

---

## C. Settings and commands with no effect or a wrong one

### C1. `consistencyscan off` during a round is undone when the round ends
- **Original:** `fdbserver/ConsistencyScan.actor.cpp:1202`, `1266-1271`, `1355-1358`
- **Trigger:** switching the scan off, or changing its rate or interval, while a round is running.
- **Effect:** the round goes on, and at its end writes back the settings it began with, "enabled" included. A scan that runs all the time can practically not be switched off.
- **Evidence:** read.
- **Ours:** copied. `crates/consistency/src/scan.rs` (`close`)
- **Fix:** change only the round's own fields at the end, and let the switch end a running round.

### C2. A consistency scan that is told to halt goes on
- **Original:** `fdbserver/ConsistencyScan.actor.cpp:1368-1371` (`break` leaves only the inner loop), `1385-1387`
- **Trigger:** the controller recruits the scan on a better process.
- **Effect:** the old role answers "halted" and begins a new round, so two scans read the whole database. While scanning is off, a halt is never answered.
- **Evidence:** read.
- **Ours:** copied. `crates/consistency/src/scan.rs:290`
- **Fix:** return after a halt, and also wait for halts while switched off.

### C3. The consistency scan can overwrite new settings after every batch
- **Original:** `fdbserver/ConsistencyScan.actor.cpp:911-924`; the same in `fdbcli/ConsistencyScanCommand.actor.cpp:44-55`
- **Trigger:** `consistencyscan ...` between the two transactions of a batch.
- **Effect:** the change is lost without a message.
- **Evidence:** read.
- **Ours:** copied. `crates/consistency/src/examination.rs` (`save_progress`)
- **Fix:** read and write in one transaction.

### C4. The progress of a consistency scan is never stored (protocol)
- **Original:** `fdbclient/include/fdbclient/ConsistencyScanInterface.actor.h:80` and `95-113` (`progress_key` is not serialised)
- **Effect:** an interrupted scan begins at the first key again. On a large database that restarts now and then, the later keys may never be checked.
- **Evidence:** read.
- **Ours:** copied. `crates/native_worker/src/scan_world.rs:346`
- **Fix:** store the key. Careful: `progressKey` has no memory of its own and would dangle as soon as it is no longer empty.

### C5. A failed round of the consistency scan counts as finished
- **Original:** `fdbserver/ConsistencyScan.actor.cpp:1248-1255`, `1261`, `1359`
- **Effect:** `status` shows one more finished round although the rest of the database was not read.
- **Evidence:** read.
- **Ours:** copied. `crates/consistency/src/scan.rs`
- **Fix:** count a round only when the last key was reached.

### C6. `fileconfigure` cannot change an existing database
- **Original:** `fdbclient/DatabaseConfiguration.cpp:400` (a blank before every option), `fdbclient/ManagementAPI.actor.cpp:491-502` (the empty first word is an unknown option)
- **Trigger:** `fileconfigure <file>` without `new`.
- **Effect:** always "ERROR: Unknown option", nothing is changed. Way round: `configure`.
- **Evidence:** measured.
- **Ours:** copied. `crates/console/src/commands/configuration_file.rs`
- **Fix:** ignore empty words. **Trap:** `DatabaseConfiguration.cpp:442-444` adds `log_engine=ssd-2` whenever the file names no log engine. Once the blank is fixed, any file would silently change the log engine of an existing database. Add it only for `new`, in the same fix.

### C7. `fileconfigure` silently ignores two settings
- **Original:** `fdbclient/DatabaseConfiguration.cpp:393-398`
- **Trigger:** `tss_storage_engine` or `perpetual_storage_wiggle_locality` in the file.
- **Effect:** success is reported, the setting is dropped.
- **Evidence:** read.
- **Ours:** copied. `crates/console/src/commands/configuration_file.rs:17`
- **Fix:** pass them on, or refuse the file.

### C8. `rangeconfig` loses settings when it changes the inside of a range
- **Original:** `fdbclient/include/fdbclient/KeyBackedRangeMap.actor.h:283` (writes `valueUpdate` instead of `val`)
- **Trigger:** changing one option on part of a configured range, when no later boundary exists inside or after it.
- **Effect:** that part keeps only the new option. Example: setting a team inside a range with three replicas loses the replication setting.
- **Evidence:** read; pinned by tests of our port.
- **Ours:** copied. `crates/management/src/ranges.rs` (`edits`, the value `stored`)
- **Fix:** write `val`.

### C9. Read versions meant as "immediate" are sent with ordinary priority
- **Original:** `fdbclient/include/fdbclient/CommitProxyInterface.h:336-351` (the constructor sets the bits in its parameter, not in the member)
- **Trigger:** internal requests that rely on the constructor, for example `fdbclient/NativeAPI.actor.cpp:3849` and `3890`.
- **Effect:** they wait in the ordinary queue and are throttled. No wrong data. The delay was not measured.
- **Evidence:** read.
- **Ours:** different, the bits are sent. `crates/native_database/src/watching.rs:70`, `versions.rs:72`
- **Fix:** write `this->flags`.

### C10. A storage cache never learns which ranges to cache
- **Original:** `fdbserver/StorageCache.actor.cpp:2150-2165`, `1769`, `1792`, `2228`
- **Trigger:** every start of a storage cache.
- **Effect:** the start reads other keys than the receiver accepts, so every range is thrown away as "Unknown private mutation".
- **Evidence:** measured in the simulator (`CacheReboot`).
- **Ours:** copied. `crates/storage_server/src/cache/upkeep.rs:46-61`
- **Fix:** read the rows of this cache under `\xff\x02/cacheKeys/`. Decide together with B12 whether the feature stays.

### C11. The same start uses the begin key as the end key
- **Original:** `fdbserver/StorageCache.actor.cpp:2169-2170`
- **Effect:** hidden behind C10. Once that is fixed, only empty ranges would be cached.
- **Evidence:** read.
- **Ours:** different, without effect today. `tests/simulation/include/CrustaceanStorageCache.h:1186`
- **Fix:** use `end`, together with C10.

### C12. A storage cache cannot read backwards
- **Original:** `fdbserver/StorageCache.actor.cpp:603-618` (compares with the end of the range instead of the begin)
- **Trigger:** a reverse range read from a storage cache.
- **Effect:** an empty answer or a failed assertion.
- **Evidence:** read. Cannot be seen today because of C10.
- **Ours:** copied. `crates/storage_server/src/cache/queries.rs`
- **Fix:** compare with `range.begin`.

### C13. A nearly full remote team is accepted
- **Original:** `fdbserver/DDRelocationQueue.actor.cpp:1529` (`bool minAvailableSpaceRatio`: every ratio but 0 becomes 1)
- **Trigger:** moving shards with physical shards (experimental) and two regions.
- **Effect:** the check for free space only works when no space at all is left.
- **Evidence:** read.
- **Ours:** copied. `crates/shard_movement/src/destinations.rs:388` (`space_ratio() == 0.0`)
- **Fix:** use `double`.

### C14. Changing the replication mode starts storage servers on log processes
- **Original:** `fdbserver/DDTeamCollection.actor.cpp:2842` and `2892`
- **Trigger:** `configure double` (or back), although enough storage processes are free.
- **Effect:** the new distributor sees "no healthy team" before it has built its first one, declares an emergency and takes the worst processes. They are removed after 30 seconds; data may move there and back.
- **Evidence:** measured.
- **Ours:** copied. `crates/shard_teams/src/enlisting.rs:638`
- **Fix:** count it as an emergency only after the first round of team building.

### C15. A setting removed from the configuration database stays active until the restart
- **Original:** `fdbserver/LocalConfiguration.actor.cpp:238-243` (clears the disk, not the memory)
- **Trigger:** a process receives a snapshot in which a knob is missing that it knew before.
- **Effect:** the old value stays in use.
- **Evidence:** model (`crates/configuration/tests/local.rs`, `a_knob_missing_from_a_snapshot_...`) and read.
- **Ours:** copied. `crates/configuration/src/local.rs` (`adopt`)
- **Fix:** clear the values in memory too.

### C16. A configuration node can miss a change for ever
- **Original:** `fdbserver/PaxosConfigConsumer.actor.cpp:89-150`
- **Trigger:** a node missed the last committed version and accepted a later one that the majority rejected.
- **Effect:** after rolling forward it holds other contents than its neighbours at the same version.
- **Evidence:** model (`crates/configuration/tests/consumer.rs`, `a_node_that_missed_...`), 3 of 600 random runs.
- **Ours:** copied. `crates/configuration/src/follower.rs`
- **Fix:** roll back to a version that is known to be committed on both sides, not just to the last but one.

### C17. A rejected configuration change stays when it was already compacted
- **Original:** `fdbserver/ConfigNode.actor.cpp:621-645` (deletes only the list of changes, not their effect)
- **Trigger:** a change on a minority is compacted before the node is rolled back.
- **Effect:** the node keeps a value the majority never accepted.
- **Evidence:** model (`a_compacted_minority_commit_is_never_undone_as_upstream`) and read.
- **Ours:** copied. `crates/configuration/src/follower.rs`
- **Fix:** compact only versions that a majority has confirmed.

### C18. The 7.1 and 7.2 client libraries cannot be loaded at their own API version
- **Original:** `fdbclient/MultiVersionTransaction.actor.cpp:993-996`, `1064-1099`
- **Trigger:** API version 710 or 720 with an external client of 7.1.67 or 7.2.9.
- **Effect:** `fdb_setup_network` fails, or the client is dropped. The usual upgrade without stopping applications is not possible for these pairs.
- **Evidence:** measured with the macOS packages. Not known for Linux.
- **Ours:** copied. `crates/native_client/src/library_symbols.rs:53`, `54`, `122`
- **Fix:** treat these functions as optional.

### C19. Three options that do nothing
- **Original:** `fdbclient/vexillographer/fdb.options:236` (`causal_read_disable`), `260` (`durability_datacenter`), `261` (`durability_risky`)
- **Effect:** every value is accepted, nothing changes. Harmless for data, the default is the strict behaviour.
- **Evidence:** read; the return code is measured.
- **Ours:** copied. `crates/native_client/src/wishes.rs:73`
- **Fix:** mark them as deprecated.

### C20. A healthy young cluster "has issues"
- **Original:** `fdbserver/Status.actor.cpp:1118` (reads a value outside the `try` meant for it)
- **Trigger:** `status` in the first seconds after a process has started.
- **Effect:** the whole section about processes is missing.
- **Evidence:** measured, 12 of 36 calls.
- **Ours:** copied. `crates/status/src/process.rs:350`
- **Fix:** move the line into the `try`.

### C21. A clear can appear several times in a change feed
- **Original:** `fdbserver/storageserver.actor.cpp:7091` (named in a FIXME there)
- **Trigger:** feeds with partly overlapping ranges and a clear across such a border.
- **Effect:** the reader gets the same clear several times. Repeating it changes nothing, but it breaks anything that counts.
- **Evidence:** read.
- **Ours:** copied in the C++ bridge. The unfinished feeds without C++ take every feed once; to be decided before they are used.
- **Fix:** collect the feeds first and add the clear once to each.

### C22. `disable_client_bypass` after the set-up ends in an assertion
- **Original:** `fdbclient/MultiVersionTransaction.actor.cpp:3019`
- **Effect:** error 4100 (internal error) and an assertion on stderr instead of `invalid_option`.
- **Evidence:** measured.
- **Ours:** copied, error code only. `crates/fdb_c/src/clients.rs` (not merged)
- **Fix:** throw `invalid_option`.

### C23. `metacluster register` with the metacluster's own name ends in an assertion
- **Original:** `fdbclient/include/fdbclient/MetaclusterRegistration.h:48`
- **Effect:** "internal error" where the name is simply taken.
- **Evidence:** measured.
- **Ours:** copied, without the assertion text. `crates/native_console/src/tenancy.rs`
- **Fix:** compare the names first and return `cluster_already_exists`.

### C24. A process of class `blob_migrator` never becomes the blob migrator
- **Original:** `fdbrpc/Locality.cpp:285-295`: only the classes `stateless`, `master` and `blob_worker` may take the role, everything else is `NeverAssign`, the class `blob_migrator` and `unset` included.
- **Trigger:** `blobrestore` on a cluster whose processes are of class `unset`, or that has a process set aside for the migrator.
- **Effect:** the restore waits for a migrator that is never recruited.
- **Evidence:** read.
- **Ours:** copied. `crates/cluster_controller/src/class.rs` (`migrator_fitness`)
- **Fix:** `BestFit` for the class `blob_migrator`, `UnsetFit` for `unset`.

### C25. Every recovery forgets the newest and the lowest compatible protocol version
- **Original:** `fdbserver/ClusterRecovery.actor.cpp:461-486` (a fresh `DBCoreState` is written; `newestProtocolVersion` and `lowestCompatibleProtocolVersion` are never copied into it)
- **Trigger:** every recovery, as soon as it has written its state the first time.
- **Effect:** the coordinators keep the constant "invalid" for both. The check that should refuse a controller that is too old (line 1502) can only act when the last recovery was interrupted in a short window. What an incompatible older controller then does to the state was not tried.
- **Evidence:** measured, read from the coordinators of a recovered original cluster.
- **Ours:** copied (`tests/simulation/include/CrustaceanLogRecovery.cpp`; the controller without C++ writes the same bytes, not merged).
- **Fix:** copy both fields from `cstate.myDBState` into `newState`.

### C26. A blob restore ends for good when its migrator dies, and leaves the database locked
- **Original:** `fdbserver/BlobMigrator.actor.cpp:112-115` (`checkIfReadyForMigration` refuses every phase from `COPYING_DATA` on with `restore_error`)
- **Trigger:** the process with the blob migrator restarts while data is copied or logs are applied.
- **Effect:** the new migrator sets the restore to "error" within five seconds. The database stays locked; clients get `database_locked` until somebody unlocks it by hand and starts again.
- **Evidence:** measured (`kill -9` ten seconds after `blobrestore`).
- **Ours:** copied. `crates/granules/src/migrating.rs` (`wait_for_manifest`)
- **Fix:** let a new migrator go on from the stored progress, or at least unlock the database and say what to do.

### C27. `audit_storage` without keys is refused, although the help shows it
- **Original:** `fdbcli/AuditStorageCommand.actor.cpp:78-89` (two words end in the branch that prints the usage)
- **Trigger:** `audit_storage ha`, as the help suggests for the whole range.
- **Effect:** harmless, no audit starts. The range has to be written out: `audit_storage ha "" \xff\xff`.
- **Evidence:** measured.
- **Ours:** to be checked in our console (`crates/console`).
- **Fix:** accept two words.

### C28. An audit gives up within seconds while a storage server is starting
- **Original:** `fdbserver/DataDistribution.actor.cpp:2989`: a failed attempt starts the range again at once, without a pause; the limit is 10,000 attempts (`fdbclient/ServerKnobs.cpp:984`).
- **Trigger:** the process of a storage server is up, but the server itself still opens its files.
- **Effect:** all attempts are used up in a few seconds, the audit ends as failed and has to be started again by hand. Meanwhile the servers and the logs are flooded with thousands of attempts per second.
- **Evidence:** measured: failed after 3.6 s; in another run the server needed 21.7 s to start and the audit had failed after 7 s.
- **Ours:** copied. `crates/shard_movement/src/scrub`
- **Fix:** wait before a range is started again.

### C29. Changing the cluster key forgets the age of forwarded addresses
- **Original:** `fdbserver/Coordination.actor.cpp:809-820`: the prefix of the times (`\xfffwdTime`) begins with the prefix of the addresses (`\xfffwd`), which is checked first. The branch for the times can never be reached.
- **Trigger:** `fdbserver -r changeclusterkey` on coordinators that forward clients to a new place.
- **Effect:** small. The time stays under the old key, so the warning `AccessOldForward` for outdated forwarding never appears under the new one.
- **Evidence:** read.
- **Ours:** copied. `crates/coordination/src/renaming.rs` (`change`)
- **Fix:** check the longer prefix first.

### C30. Four settings exist twice, and the server's copy cannot be set
- **Original:** `fdbclient/ServerKnobCollection.cpp:50`: a name is offered to the client's settings first, and to the server's only if the client does not know it. `backup_lock_bytes`, `fastrestore_atomicop_weight`, `global_config_refresh_timeout` and `versions_per_second` belong to both.
- **Trigger:** `fdbserver --knob_backup_lock_bytes=...` (or one of the other three).
- **Effect:** only the client's copy changes, without a message. The server's roles keep the usual value: the backup worker keeps its lock of 3 GB, the GRV proxy its timeout of 10 s, and all roles count with 1,000,000 versions per second.
- **Evidence:** read.
- **Ours:** copied. `crates/knobs/src/table.rs` (`SERVER_VERSIONS_PER_SECOND` and the like, not merged)
- **Fix:** set both copies, or give the server's four settings their own names.

---

## D. Misleading output, leaks, dead code

### D1. `TLogRejoinSlow` reports a negative time
- **Original:** `fdbserver/TagPartitionedLogSystem.actor.cpp:3366` (`startTime - now()`)
- **Evidence:** measured, `Elapsed="-60.0003"`.
- **Ours:** copied. `crates/log_system/src/rejoining.rs:63`
- **Fix:** turn the subtraction round.

### D2. `status` shows the last change of the storage wiggle as 1970 (protocol)
- **Original:** `fdbserver/include/fdbserver/DataDistributorInterface.h:183` (two fields are not serialised)
- **Evidence:** the message is measured, the output is read.
- **Ours:** copied. `crates/wire/src/interface/distributor.rs:71`
- **Fix:** serialise both times.

### D3. Two audit events always show an empty `ClaimRange`
- **Original:** `fdbserver/storageserver.actor.cpp:5169` (a local variable hides the one of `5034`)
- **Evidence:** measured. The results of the audit are right.
- **Ours:** copied. `tests/simulation/include/CrustaceanStorageAudit.h:105`, `538`
- **Fix:** remove the second declaration.

### D4. Copying a change feed counts writes as clears
- **Original:** `fdbserver/storageserver.actor.cpp:7680`
- **Effect:** the counter `KVSystemClearRanges` grows although nothing was cleared.
- **Evidence:** read.
- **Ours:** copied. `tests/simulation/include/CrustaceanStorageFeeds.h:168`
- **Fix:** remove the line.

### D5. `MinReadLoad` is always -1
- **Original:** `fdbserver/DDShardTracker.actor.cpp:1335`, `1357` (the minimum starts at -1)
- **Evidence:** read.
- **Ours:** copied. `crates/shard_movement/src/surveys.rs:167`
- **Fix:** start at the largest value.

### D6. Misspelt event name `StorangeServerUnhealthy`
- **Original:** `fdbserver/DDTeamCollection.actor.cpp:1786`, `1792`
- **Effect:** alerts on `StorageServerUnhealthy` never fire.
- **Evidence:** measured.
- **Ours:** copied. `crates/shard_teams/src/vitals.rs:194`
- **Fix:** correct the name and mention it in the release notes.

### D7. Two wrong texts
- **Original:** `flow/TLSConfig.actor.cpp:319` (an unreadable CA file is called "TLS Key" when files are read again), `fdbclient/NativeAPI.actor.cpp:2614` (no line end)
- **Evidence:** the first is read, the second measured.
- **Ours:** different. `crates/tls/src/settings.rs:129`
- **Fix:** correct the texts.

### D8. An event about a server reads an address that was just deleted
- **Original:** `fdbserver/DDTeamCollection.actor.cpp:110-112` (prints the element *after* the erased one, possibly the end of the set)
- **Effect:** `InvalidLocalityNoLongerExists` names the wrong address; for the last one it is undefined behaviour.
- **Evidence:** read.
- **Ours:** the wrong address is copied, the read beyond the end is not. `crates/shard_teams/src/steering.rs:72-84`
- **Fix:** keep the address before erasing it.

### D9. `status` can show uninitialised numbers
- **Original:** `fdbserver/Status.actor.cpp:205-210` (the fields stay unset when the text cannot be read)
- **Trigger:** a counter that is missing or malformed in a trace event.
- **Evidence:** measured while comparing 24,000 generated status reports.
- **Ours:** different, missing parts are 0. `crates/status/src/counter.rs`
- **Fix:** set the fields to 0 first.

### D10. Addresses of change feed clients are never forgotten
- **Original:** `fdbserver/storageserver.actor.cpp:1896` (looking up inserts), called at `3935` and `3583`
- **Effect:** small leak, one entry per client address until the storage server restarts.
- **Evidence:** read.
- **Ours:** still C++ in the bridge; the unfinished feeds without C++ do not insert.
- **Fix:** use `find()`.

### D11. The backup worker counts memory as used that is already free
- **Original:** `fdbserver/BackupWorker.actor.cpp:374-384` together with `990-994` (the size is stored in the *first* message of a block but given back with the *last*)
- **Effect:** the limit fills up although the memory is free, and pulling slows down until the whole queue is empty.
- **Evidence:** read.
- **Ours:** different, the space goes back with the block. `crates/backup/src/messages.rs`
- **Fix:** remember the size of the block until its last message goes.

### D12. A finished data move is never taken off the list
- **Original:** `fdbserver/DDRelocationQueue.actor.cpp:1868-1875` (compares with the value that would be inserted, `fdbclient/include/fdbclient/KeyRangeMap.h:52`, not with the stored one)
- **Effect:** `DequeueDataMoveOnSuccess` can never happen. Old entries stay until something else replaces them.
- **Evidence:** read.
- **Ours:** copied, the step is left out. `crates/shard_movement/src/relocator.rs` (`mark_copied`)
- **Fix:** look at the ranges that are really in the map.

### D13. A repeated task ignores the priority it is given
- **Original:** `flow/include/flow/genericactors.actor.h:1332-1366` (`taskID` is never used)
- **Evidence:** read.
- **Ours:** copied. `crates/encryption/src/proxy.rs`
- **Fix:** pass it to the waits, or remove it.

### D14. Endpoints that nobody answers (protocol)
- **Original:** `fdbserver/include/fdbserver/DataDistributorInterface.h:39` (split a range), `fdbclient/include/fdbclient/ClusterInterface.h:35` (failure monitoring), and the failure check of the encrypt key proxy, which the controller asks (`fdbserver/ClusterController.actor.cpp:2537`) and `fdbserver/EncryptKeyProxy.actor.cpp` never reads
- **Effect:** none known; whoever sends such a request waits for ever.
- **Evidence:** read; the key proxy is measured.
- **Ours:** copied. `crates/native_worker/src/key_proxy/counter.rs` (`_unserved_failure`)
- **Fix:** answer or remove them.

### D15. Different messages share one identifier (protocol)
- **Original:** `fdbclient/include/fdbclient/StorageServerInterface.h:406`, `530`, `931`, `1148` and `390`, `503`, `906`; also `BlobGranuleCommon.h:212` with `VersionVector.h:35`, `BlobGranuleCommon.h:302` with `413`, `CommitProxyInterface.h:679` with `DataDistributorInterface.h:115`, `TLogInterface.h:424` with `WorkerInterface.actor.h:953`
- **Effect:** a message read as the wrong one of these types is not noticed.
- **Evidence:** read.
- **Ours:** copied, must stay equal on the wire. `crates/wire/src/interface/`
- **Fix:** give every message its own number and test that they are unique.

### D16. macOS: network traffic is read from the wrong kind of message
- **Original:** `flow/Platform.actor.cpp:1216` (`=` instead of `==`)
- **Effect:** undefined behaviour, small; no crash was seen.
- **Evidence:** read.
- **Ours:** not there, own code. `crates/native_vitals/src/machine.rs`
- **Fix:** compare.

### D17. A blob manager replaced at its start leaves a ghost behind
- **Original:** `fdbserver/BlobManager.actor.cpp:3635` and `5772-5780`: `checkBlobWorkerList` is added to the collection of tasks after that collection has already failed. It waits in the queue, holds the manager's data, and the data holds the queue.
- **Trigger:** a newer manager is already known when an older one starts.
- **Effect:** the task runs until the process ends. It reads the list of blob workers from the database every second and watches the workers for a manager that no longer exists.
- **Evidence:** seen in the original's simulator (BlobGranuleCorrectness, seed 9903).
- **Ours:** copied. `crates/granules/src/manager/desk.rs` (`rely_on`). Without C++ the ghost ends by itself, because the role closes its database.
- **Fix:** end the waiting tasks together with the manager.

### D18. An audit of replicas records the wrong range without the key that is wrong
- **Original:** `fdbserver/storageserver.actor.cpp:5634` (the range ends after the last *equal* key) and `5716` (this range is stored as faulty)
- **Trigger:** `audit_storage replica` or `ha` finds a key that differs.
- **Effect:** the stored progress marks equal keys as wrong, and the key that differs is in no faulty range. Whoever repairs by these ranges looks in the wrong place. Only the event `SSAuditStorageShardReplicaError` names the key. The result of the audit as a whole is right.
- **Evidence:** measured.
- **Ours:** the storage server without C++ does not audit yet.
- **Fix:** end the stored range behind the first key that differs.

### D19. The time limit of a storage commit never acts
- **Original:** `fdbserver/storageserver.actor.cpp:11967-11975`: the limit of 200 s (`MAX_STORAGE_COMMIT_TIME`) is made anew in every pass of a loop, and another branch ends each pass after 60 s.
- **Trigger:** a commit of the storage engine that hangs or takes longer than 200 s.
- **Effect:** a server whose disk hangs waits for ever and only writes `CommitTooLong` every 60 s. For a commit that is merely slow this is the better behaviour: with a working limit the server would end, and its data would be fetched again from the others.
- **Evidence:** measured: three original servers wrote `CommitTooLong` six times for one commit and went on.
- **Ours:** copied. `crates/native_worker/src/storage/rounds.rs`
- **Fix:** make the limit once before the loop, and choose a longer one.

---

## E. Suspected only

Check these before spending time on a fix.

| | What | Original | Ours |
|---|---|---|---|
| E1 | The commit proxy assumes that every server has a tag and an entry in the metadata. If one is missing, every recovery ends in an assertion that does not name the key. Seen once, after damage on purpose. | `fdbserver/ApplyMetadataMutation.cpp:44-45` | not checked |
| E2 | An error in the storage wiggle goes unnoticed; it ends the distributor later, when the wiggle is switched off. | `fdbserver/DDTeamCollection.actor.cpp:2435`, `2456-2464` | copied, `crates/native_worker/src/distributor/wiggling.rs` (not merged) |
| E3 | The list of streams of a change feed keeps every border, so it grows on a long-lived feed. | `fdbserver/storageserver.actor.cpp:773-804` | copied |
| E4 | A configuration change published while a process receives its first snapshot is not sent to that process. | `fdbserver/ConfigBroadcaster.actor.cpp:485-486` | copied, `crates/configuration/src/broadcaster.rs` (`register`) |
| E5 | With a single configuration node, a reader can see a change that is not durable yet. After a crash it stops without a message. | `fdbserver/PaxosConfigConsumer.actor.cpp` | copied |
| E6 | Removing a failed server deletes the record of a data move but not its checkpoints. | `fdbserver/MoveKeys.actor.cpp:2719-2731` | copied |
| E7 | The final check of an audit can hang when it holds the last place in its budget, and can lose an error. Noted while porting, not looked at again. | `fdbserver/DataDistribution.actor.cpp`, from `2480` | different, `crates/shard_movement/src/scrub/` |

---

## F. Only in the simulator and the tests

None of these concerns a running cluster, but they hide other bugs.

| | What | Original | Ours |
|---|---|---|---|
| F1 | Coroutines get a stack of only 32 KB. On Apple silicon RocksDB runs over it: the official server crashed in 12 of 33 simulation tests (measured). | `fdbserver/coroimpl/CoroFlow.actor.cpp:62` | 1 MB, `tests/simulation/patches/coroutine.patch` |
| F2 | The test for damaged storage writes everything and then goes on with a null pointer when the damage is switched off (`return` is missing). | `fdbserver/storageserver.actor.cpp:12316-12318` | repaired, `tests/simulation/patches/bug-injection.patch` |
| F3 | `StorageCorruption` cannot pass: its load writes the same bytes again, so lost writes cannot be seen (measured). | `tests/negative/StorageCorruption.toml` | unchanged |
| F4 | Two unit test files are not valid TOML (quotes are missing), so they never run. | `tests/BGServerCommonUnit.toml`, `tests/BlobManagerUnit.toml` | repaired, `tests/simulation/patches/specs.patch` |
| F5 | The simulated UDP socket names descriptor 0. If the standard input is a socket, a run hangs in `send` (measured). | `fdbrpc/sim2.actor.cpp:2833` | unchanged, runs are started with `< /dev/null` |
| F6 | `CacheTest` 3501, `CacheKilled` 3504 and 3506 hang (measured). Probably a consequence of B12 and C10. | `fdbserver/StorageCache.actor.cpp` | same |
