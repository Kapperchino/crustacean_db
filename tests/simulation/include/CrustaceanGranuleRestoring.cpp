#include "CrustaceanGranuleRestoring.h"
#include "CrustaceanDepot.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/MoveKeys.actor.h"
#include "fdbserver/WaitFailure.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/genericactors.actor.h"

using CrustaceanNames = Standalone<VectorRef<StringRef>>;

static uint64_t encode(const CrustaceanNames& names) {
	return reinterpret_cast<uint64_t>(new CrustaceanNames(names));
}
static uint64_t encode(const CrustaceanMigratorLogs& logs) {
	return reinterpret_cast<uint64_t>(new CrustaceanMigratorLogs(logs));
}
static uint64_t encode(const std::pair<Version, Tag>&) {
	return 0;
}

CrustaceanManifestKnobs crustaceanManifestKnobs() {
	return { SERVER_KNOBS->BLOB_MANIFEST_RW_ROWS,
		     SERVER_KNOBS->BLOB_RESTORE_MANIFEST_FILE_MAX_SIZE,
		     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_CHUNK_BYTES,
		     SERVER_KNOBS->BLOB_RESTORE_MANIFEST_RETENTION_MAX,
		     toCrustacean(StringRef(SERVER_KNOBS->BLOB_RESTORE_MANIFEST_URL)) };
}

static BlobRestoreRangeState toRangeState(const Standalone<StringRef>& progress) {
	if (progress.empty()) {
		return std::make_pair(KeyRangeRef(), BlobRestoreState(BlobRestorePhase::DONE));
	}
	BinaryReader reader(progress, IncludeVersion());
	KeyRange range;
	Standalone<BlobRestoreState> state;
	reader >> range >> state;
	return std::make_pair(range, state);
}

static Future<Void> advanceTo(const Database& database,
                              const KeyRange& range,
                              const Standalone<BlobRestoreState>& status,
                              const Optional<BlobRestorePhase>& expected) {
	Value stored = blobRestoreCommandValueFor(status);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_granule_restore_advance(database.getPtr(),
		                                          toCrustacean(range),
		                                          SERVER_KNOBS->BLOB_MANIFEST_RW_ROWS,
		                                          toCrustacean(stored),
		                                          expected.present() ? int32_t(expected.get()) : -1,
		                                          completion);
	});
}

Future<BlobRestoreRangeState> BlobRestoreController::getRangeState(Reference<BlobRestoreController> const& self) {
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_granule_restore_progress(
		               self->db_.getPtr(), toCrustacean(self->range_), SERVER_KNOBS->BLOB_MANIFEST_RW_ROWS, completion);
	           }),
	           [](const Standalone<StringRef>& progress) { return toRangeState(progress); });
}
Future<bool> BlobRestoreController::isRestoring(Reference<BlobRestoreController> const& self) {
	return map(getRangeState(self), [](const BlobRestoreRangeState& state) {
		return !state.first.empty() && state.second.phase != BlobRestorePhase::DONE;
	});
}
Future<Optional<BlobRestoreState>> BlobRestoreController::getState(Reference<BlobRestoreController> const& self) {
	return map(getRangeState(self), [](const BlobRestoreRangeState& state) {
		return state.first.empty() ? Optional<BlobRestoreState>() : Optional<BlobRestoreState>(state.second);
	});
}
Future<Version> BlobRestoreController::getTargetVersion(Reference<BlobRestoreController> const& self,
                                                        Version const& otherwise) {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_granule_restore_target(self->db_.getPtr(),
		                                         toCrustacean(self->range_),
		                                         SERVER_KNOBS->BLOB_MANIFEST_RW_ROWS,
		                                         otherwise,
		                                         completion);
	});
}
Future<Void> BlobRestoreController::updateState(Reference<BlobRestoreController> const& self,
                                                Standalone<BlobRestoreState> const& status,
                                                Optional<BlobRestorePhase> const& expected) {
	return advanceTo(self->db_, self->range_, status, expected);
}
Future<Void> BlobRestoreController::updateState(Reference<BlobRestoreController> const& self,
                                                BlobRestorePhase const& phase,
                                                Optional<BlobRestorePhase> const& expected) {
	Standalone<BlobRestoreState> status;
	status.phase = phase;
	return advanceTo(self->db_, self->range_, status, expected);
}
Future<Void> BlobRestoreController::updateError(Reference<BlobRestoreController> const& self,
                                                Standalone<StringRef> const& message) {
	Standalone<BlobRestoreState> status;
	status.error = StringRef(status.arena(), message);
	status.phase = BlobRestorePhase::ERROR;
	return advanceTo(self->db_, self->range_, status, {});
}

Future<std::string> getMutationLogUrl() {
	return map(CrustaceanActor<Standalone<StringRef>>::run([](CrustaceanCompletion completion) {
		           return crustacean_granule_log_folder(toCrustacean(StringRef(SERVER_KNOBS->BLOB_RESTORE_MLOGS_URL)),
		                                                completion);
	           }),
	           [](const Standalone<StringRef>& folder) { return folder.toString(); });
}

CrustaceanBlobMigrator::CrustaceanBlobMigrator(const BlobMigratorInterface& interf,
                                               const Reference<AsyncVar<ServerDBInfo> const>& db)
  : interf(interf), database(openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True)) {}

Future<Void> blobMigrator(BlobMigratorInterface const& interf, Reference<AsyncVar<ServerDBInfo> const> const& db) {
	TraceEvent("StartBlobMigrator", interf.id()).detail("Interface", interf.id().toString());
	CrustaceanBlobMigrator* migrator = new CrustaceanBlobMigrator(interf, db);
	CrustaceanMigratorRhythm rhythm{ SERVER_KNOBS->BLOB_MIGRATOR_CHECK_INTERVAL,
		                             SERVER_KNOBS->BLOB_MIGRATOR_ERROR_RETRIES,
		                             SERVER_KNOBS->SPLIT_METRICS_MAX_ROWS,
		                             CLIENT_KNOBS->KRM_GET_RANGE_LIMIT,
		                             CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES };
	CrustaceanManifestKnobs knobs = crustaceanManifestKnobs();
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_migrator_serve(migrator,
		                                      migrator->database.getPtr(),
		                                      toCrustacean(interf.id()),
		                                      &rhythm,
		                                      &knobs,
		                                      toCrustacean(StringRef(SERVER_KNOBS->BLOB_RESTORE_MLOGS_URL)),
		                                      completion);
	});
}

namespace {

template <class... Cases>
struct Match : Cases... {
	using Cases::operator()...;
};
template <class... Cases>
Match(Cases...) -> Match<Cases...>;

template <class Request>
void refuse(const Request& request, const Error& error) {
	if constexpr (std::is_same_v<Request, ReplyPromise<KeyValueStoreType>>) {
		request.sendError(error);
	} else {
		request.reply.sendError(error);
	}
}

} // namespace

extern "C" {

CrustaceanOperation* crustacean_depot_list(const CrustaceanDepotStore* store) {
	return toOperation(guarded([&]() -> Future<CrustaceanNames> {
		return map((*store)->listFiles("",
		                               [](const std::string& path) {
			                               return crustacean_granule_manifest_holds_rows(
			                                          toCrustacean(StringRef(path))) != 0;
		                               }),
		           [](const BackupContainerFileSystem::FilesAndSizesT& files) {
			           CrustaceanNames names;
			           for (const auto& file : files) {
				           names.push_back_deep(names.arena(), StringRef(file.first));
			           }
			           return names;
		           });
	}));
}
CrustaceanBlobItems<StringRef> crustacean_depot_list_view(const CrustaceanNames* names) {
	return toItems(static_cast<const VectorRef<StringRef>&>(*names));
}
void crustacean_depot_list_drop(CrustaceanNames* names) {
	delete names;
}
CrustaceanOperation* crustacean_granule_log_folders(CrustaceanKey base) {
	return toOperation(guarded([&]() -> Future<Optional<Value>> {
		return map(IBackupContainer::listContainers(toRef(base).toString(), {}),
		           [](const std::vector<std::string>& folders) {
			           return folders.empty() ? Optional<Value>() : Optional<Value>(Value(folders.back()));
		           });
	}));
}

void crustacean_blob_migrator_drop(CrustaceanBlobMigrator* migrator) {
	delete migrator;
}
Standalone<StringRef>* crustacean_blob_migrator_address(const CrustaceanBlobMigrator* migrator) {
	return new Standalone<StringRef>(StringRef(migrator->interf.address().toString()));
}
Standalone<StringRef>* crustacean_error_text(int32_t code) {
	return new Standalone<StringRef>(StringRef(Error::fromCode(code).what()));
}
CrustaceanOperation* crustacean_blob_migrator_health(const CrustaceanBlobMigrator* migrator) {
	return toOperation(waitFailureServer(migrator->interf.waitFailure.getFuture()));
}
CrustaceanOperation* crustacean_blob_migrator_halt(const CrustaceanBlobMigrator* migrator) {
	return new CrustaceanMailroom<CrustaceanMigratorCall, HaltBlobMigratorRequest>(
	    migrator->interf.haltBlobMigrator.getFuture());
}
CrustaceanOperation* crustacean_blob_migrator_question(const CrustaceanBlobMigrator* migrator) {
	const StorageServerInterface& server = migrator->interf.ssi;
	return new CrustaceanMailroom<CrustaceanMigratorCall,
	                              GetShardStateRequest,
	                              WaitMetricsRequest,
	                              SplitMetricsRequest,
	                              GetStorageMetricsRequest,
	                              ReplyPromise<KeyValueStoreType>>(server.getShardState.getFuture(),
	                                                               server.waitMetrics.getFuture(),
	                                                               server.splitMetrics.getFuture(),
	                                                               server.getStorageMetrics.getFuture(),
	                                                               server.getKeyValueStoreType.getFuture());
}
CrustaceanOperation* crustacean_blob_migrator_unsupported(const CrustaceanBlobMigrator* migrator) {
	const StorageServerInterface& server = migrator->interf.ssi;
	return new CrustaceanMailroom<CrustaceanMigratorCall,
	                              SplitRangeRequest,
	                              StorageQueuingMetricsRequest,
	                              ReadHotSubRangeRequest,
	                              GetKeyValuesStreamRequest,
	                              GetKeyRequest,
	                              GetKeyValuesRequest,
	                              GetValueRequest,
	                              GetCheckpointRequest,
	                              FetchCheckpointRequest,
	                              UpdateCommitCostRequest,
	                              FetchCheckpointKeyValuesRequest>(server.getRangeSplitPoints.getFuture(),
	                                                               server.getQueuingMetrics.getFuture(),
	                                                               server.getReadHotRanges.getFuture(),
	                                                               server.getKeyValuesStream.getFuture(),
	                                                               server.getKey.getFuture(),
	                                                               server.getKeyValues.getFuture(),
	                                                               server.getValue.getFuture(),
	                                                               server.checkpoint.getFuture(),
	                                                               server.fetchCheckpoint.getFuture(),
	                                                               server.updateCommitCostRequest.getFuture(),
	                                                               server.fetchCheckpointKeyValues.getFuture());
}
CrustaceanMigratorCallView crustacean_migrator_call_view(const CrustaceanMigratorCall* call) {
	CrustaceanMigratorCallView view{};
	view.kind = call->request.index();
	std::visit(Match{ [&](const WaitMetricsRequest& request) { view.range = toCrustacean(request.keys); },
	                  [&](const SplitMetricsRequest& request) {
		                  view.range = toCrustacean(request.keys);
		                  view.bytes = request.limits.bytes;
	                  },
	                  [&](const HaltBlobMigratorRequest& request) {
		                  view.requester[0] = request.requesterID.first();
		                  view.requester[1] = request.requesterID.second();
	                  },
	                  [](const auto&) {} },
	           call->request);
	return view;
}
void crustacean_migrator_call_answer(const CrustaceanMigratorCall* call, const CrustaceanMigratorAnswer* answer) {
	std::visit(Match{ [&](const GetShardStateRequest& request) {
		                 request.reply.send(GetShardStateReply(answer->amount, answer->amount));
	                 },
	                  [&](const WaitMetricsRequest& request) {
		                  StorageMetrics metrics;
		                  metrics.bytes = answer->amount;
		                  request.reply.send(metrics);
	                  },
	                  [&](const SplitMetricsRequest& request) {
		                  SplitMetricsReply reply;
		                  for (const CrustaceanKey& key : answer->keys) {
			                  reply.splits.push_back_deep(reply.splits.arena(), toRef(key));
		                  }
		                  reply.more = answer->more;
		                  request.reply.send(reply);
	                  },
	                  [&](const GetStorageMetricsRequest& request) {
		                  StorageMetrics metrics;
		                  metrics.bytes = answer->amount;
		                  GetStorageMetricsReply reply;
		                  reply.load = metrics;
		                  reply.available = StorageMetrics();
		                  reply.capacity = StorageMetrics();
		                  reply.bytesInputRate = 0;
		                  reply.versionLag = 0;
		                  reply.lastUpdate = now();
		                  request.reply.send(reply);
	                  },
	                  [](const ReplyPromise<KeyValueStoreType>& reply) { reply.send(KeyValueStoreType::MEMORY); },
	                  [](const HaltBlobMigratorRequest& request) { request.reply.send(Void()); },
	                  [](const auto&) { UNREACHABLE(); } },
	           call->request);
}
void crustacean_migrator_call_refuse(const CrustaceanMigratorCall* call, CrustaceanOutcome outcome) {
	std::visit([&](const auto& request) { refuse(request, toError(outcome)); }, call->request);
}
void crustacean_migrator_call_drop(CrustaceanMigratorCall* call) {
	delete call;
}
CrustaceanOperation* crustacean_blob_migrator_join(const CrustaceanBlobMigrator* migrator) {
	return toOperation(guarded([&] { return addStorageServer(migrator->database, migrator->interf.ssi); }));
}
Standalone<StringRef>* crustacean_blob_migrator_ownership(const CrustaceanBlobMigrator* migrator) {
	return new Standalone<StringRef>(
	    keyServersValue(std::vector<UID>({ migrator->interf.ssi.id() }), std::vector<UID>(), UID(), UID()));
}
CrustaceanOperation* crustacean_transaction_raw_read_version(CrustaceanBackupTransaction* transaction) {
	return toOperation(guarded([&] { return nativeTransaction(transaction).getRawReadVersion(); }));
}
CrustaceanOperation* crustacean_blob_migrator_describe(CrustaceanBlobMigrator* migrator, CrustaceanKey folder) {
	const auto described = guarded([&] {
		migrator->logs = IBackupContainer::openContainer(toRef(folder).toString(), {}, {});
		return migrator->logs->describeBackup(true);
	});
	return toOperation(map(described, [](const BackupDescription& logs) {
		return CrustaceanMigratorLogs{ logs.minLogBegin.orDefault(invalidVersion),
			                           logs.contiguousLogEnd.orDefault(invalidVersion),
			                           logs.minLogBegin.present(),
			                           logs.contiguousLogEnd.present() };
	}));
}
CrustaceanMigratorLogs crustacean_blob_migrator_logs_take(CrustaceanMigratorLogs* logs) {
	CrustaceanMigratorLogs taken = *logs;
	delete logs;
	return taken;
}
CrustaceanOperation* crustacean_blob_migrator_covers(const CrustaceanBlobMigrator* migrator,
                                                     int64_t first,
                                                     int64_t last,
                                                     CrustaceanBlobItems<CrustaceanMigratorPortion> portions) {
	Standalone<VectorRef<KeyRangeRef>> ranges;
	for (const CrustaceanMigratorPortion& portion : portions) {
		ranges.push_back_deep(ranges.arena(), toRef(portion.range));
	}
	const auto files =
	    guarded([&] { return migrator->logs->getRestoreSet(last, ranges, OnlyApplyMutationLogs::True, first); });
	return toOperation(map(files, [](const Optional<RestorableFileSet>& files) { return int(files.present()); }));
}
CrustaceanOperation* crustacean_blob_migrator_replay(CrustaceanBlobMigrator* migrator,
                                                     CrustaceanKey tag,
                                                     CrustaceanKey folder,
                                                     CrustaceanBlobItems<CrustaceanMigratorPortion> portions,
                                                     int64_t target) {
	Standalone<VectorRef<KeyRangeRef>> ranges;
	Standalone<VectorRef<Version>> versions;
	for (const CrustaceanMigratorPortion& portion : portions) {
		ranges.push_back_deep(ranges.arena(), toRef(portion.range));
		versions.push_back(versions.arena(), portion.since);
	}
	return toOperation(guarded([&] {
		return migrator->agent.restore(migrator->database,
		                               Optional<Database>(),
		                               Key(toRef(tag)),
		                               Key(toRef(folder)),
		                               Optional<std::string>(),
		                               ranges,
		                               versions,
		                               WaitForComplete::True,
		                               target,
		                               Verbose::True,
		                               ""_sr,
		                               ""_sr,
		                               LockDB::True,
		                               UnlockDB::True,
		                               OnlyApplyMutationLogs::True);
	}));
}
}
