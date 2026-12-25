#include "CrustaceanBackupWorker.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

using BackupContainerReference = Reference<IBackupContainer>;
using BackupFileReference = Reference<IBackupFile>;
using LogSystemReference = Reference<ILogSystem>;
using CipherKeys = std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>>;

static uint64_t encode(const Optional<BackupContainerReference>& container) {
	return container.present() ? reinterpret_cast<uint64_t>(new BackupContainerReference(container.get())) : 0;
}
static uint64_t encode(const BackupFileReference& file) {
	return reinterpret_cast<uint64_t>(new BackupFileReference(file));
}
static uint64_t encode(const CipherKeys& keys) {
	return reinterpret_cast<uint64_t>(new CipherKeys(keys));
}

CrustaceanBackupCluster::CrustaceanBackupCluster(BackupInterface const& interf,
                                                 UID const& id,
                                                 Reference<AsyncVar<ServerDBInfo> const> const& db,
                                                 Future<Version> (*knownCommitted)(Database const&))
  : interf(interf), id(id), db(db), knownCommitted(knownCommitted),
    database(openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True)),
    counters("BackupWorker", id.toString()) {
	specialCounter(counters, "SavedVersion", [this]() { return gauge(&CrustaceanGauges::saved); });
	specialCounter(counters, "MinKnownCommittedVersion", [this]() { return gauge(&CrustaceanGauges::knownCommitted); });
	specialCounter(counters, "MsgQ", [this]() { return gauge(&CrustaceanGauges::queued); });
	specialCounter(counters, "BufferedBytes", [this]() { return gauge(&CrustaceanGauges::bufferedBytes); });
	specialCounter(counters, "AvailableBytes", [this]() { return gauge(&CrustaceanGauges::availableBytes); });
	logger =
	    counters.traceCounters("BackupWorkerMetrics", id, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "BackupWorkerMetrics");
}

CrustaceanBackupCluster::~CrustaceanBackupCluster() {
	logger.cancel();
	if (gauged.context) {
		gauged.drop(gauged.context);
	}
}

struct CrustaceanBackupCursor {
	Reference<ILogSystem::IPeekCursor> peek;
};
struct CrustaceanMessage {
	int64_t version;
	uint32_t sub;
	int32_t forRecovery;
	CrustaceanKey text;
};
struct CrustaceanRecovery {
	uint64_t epoch;
	int32_t started, stage;
};

static bool isForRecovery(VectorRef<Tag> tags) {
	return std::any_of(tags.begin(), tags.end(), [](const Tag& tag) {
		return tag.locality == tagLocalitySpecial || tag.locality == tagLocalityTxs;
	});
}

extern "C" {

void crustacean_cluster_drop(CrustaceanBackupCluster* cluster) {
	delete cluster;
}
CrustaceanRecovery crustacean_cluster_recovery(const CrustaceanBackupCluster* cluster) {
	const ServerDBInfo& info = cluster->db->get();
	return { info.recoveryCount, info.recoveryState != RecoveryState::UNINITIALIZED, int32_t(info.recoveryState) };
}
Standalone<StringRef>* crustacean_cluster_log_servers(const CrustaceanBackupCluster* cluster) {
	return new Standalone<StringRef>(describe(cluster->db->get().logSystemConfig.tLogs));
}
CrustaceanOperation* crustacean_cluster_changed(const CrustaceanBackupCluster* cluster) {
	return toOperation(cluster->db->onChange());
}
LogSystemReference* crustacean_cluster_logs(const CrustaceanBackupCluster* cluster) {
	LogSystemReference logs = ILogSystem::fromServerDBInfo(cluster->id, cluster->db->get(), true);
	return logs.isValid() && logs->hasPseudoLocality(tagLocalityBackup) ? new LogSystemReference(logs) : nullptr;
}
CrustaceanOperation* crustacean_cluster_known_committed(const CrustaceanBackupCluster* cluster) {
	return toOperation(cluster->knownCommitted(cluster->database));
}
CrustaceanOperation* crustacean_cluster_answer_health_checks(const CrustaceanBackupCluster* cluster) {
	return toOperation(waitFailureServer(cluster->interf.waitFailure.getFuture()));
}
CrustaceanOperation* crustacean_cluster_announce_finished(const CrustaceanBackupCluster* cluster, uint64_t epoch) {
	return toOperation(brokenPromiseToNever(
	    cluster->db->get().clusterInterface.notifyBackupWorkerDone.getReply(BackupWorkerDoneRequest(cluster->id, epoch))));
}
CrustaceanOperation* crustacean_cluster_container(const CrustaceanBackupCluster* cluster, CrustaceanBackupUid job) {
	return toOperation(BackupConfig(UID(job.part[0], job.part[1])).backupContainer().get(cluster->database.getReference()));
}
CrustaceanOperation* crustacean_cluster_keyring(const CrustaceanBackupCluster* cluster,
                                                const CrustaceanKey* sealed,
                                                size_t count) {
	return toOperation(guarded([&] {
		std::unordered_set<BlobCipherDetails> details;
		for (size_t i = 0; i < count; i++) {
			ArenaReader reader(Arena(), toRef(sealed[i]), AssumeVersion(ProtocolVersion::withEncryptionAtRest()));
			MutationRef mutation;
			reader >> mutation;
			mutation.updateEncryptCipherDetails(details);
		}
		return GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
		    cluster->db, details, BlobCipherMetrics::BLOB_GRANULE);
	}));
}
void crustacean_cluster_expose(CrustaceanBackupCluster* cluster, CrustaceanGauged gauged) {
	cluster->gauged = gauged;
}

CrustaceanOutcome crustacean_keyring_open(const CipherKeys* keys, CrustaceanKey sealed) {
	return attempted([&] {
		ArenaReader reader(Arena(), toRef(sealed), AssumeVersion(g_network->protocolVersion()));
		MutationRef mutation;
		reader >> mutation;
		Arena arena;
		StringRef opened;
		mutation.decrypt(*keys, arena, BlobCipherMetrics::BACKUP, &opened);
		return new Standalone<StringRef>(opened, arena);
	});
}
void crustacean_keyring_drop(CipherKeys* keys) {
	delete keys;
}

LogSystemReference* crustacean_logs_clone(const LogSystemReference* logs) {
	return new LogSystemReference(*logs);
}
void crustacean_logs_drop(LogSystemReference* logs) {
	delete logs;
}
int32_t crustacean_logs_same(const LogSystemReference* first, const LogSystemReference* second) {
	return *first == *second;
}
uint64_t crustacean_logs_oldest_epoch(const LogSystemReference* logs) {
	return (*logs)->getOldestBackupEpoch();
}
void crustacean_logs_pop(const LogSystemReference* logs, int64_t through, CrustaceanBackupTag tag) {
	(*logs)->pop(through, (*logs)->getPseudoPopTag(toTag(tag), ProcessClass::BackupClass));
}
CrustaceanBackupCursor* crustacean_logs_peek(const LogSystemReference* logs, CrustaceanBackupUid id, int64_t from, CrustaceanBackupTag tag) {
	return new CrustaceanBackupCursor{ (*logs)->peekLogRouter(UID(id.part[0], id.part[1]),
		                                                from,
		                                                toTag(tag),
		                                                SERVER_KNOBS->LOG_ROUTER_PEEK_FROM_SATELLITES_PREFERRED) };
}

void crustacean_cursor_drop(CrustaceanBackupCursor* cursor) {
	delete cursor;
}
CrustaceanOperation* crustacean_backup_cursor_more(CrustaceanBackupCursor* cursor) {
	return toOperation(guarded([&] { return cursor->peek->getMore(TaskPriority::TLogCommit); }));
}
int32_t crustacean_cursor_has_message(const CrustaceanBackupCursor* cursor) {
	return cursor->peek->hasMessage();
}
Arena* crustacean_cursor_new_chunk(const CrustaceanBackupCursor* cursor, const Arena* previous) {
	const Arena& arena = cursor->peek->arena();
	return arena.sameArena(previous ? *previous : Arena()) ? nullptr : new Arena(arena);
}
CrustaceanMessage crustacean_cursor_take(CrustaceanBackupCursor* cursor) {
	ILogSystem::IPeekCursor& peek = *cursor->peek;
	LogMessageVersion at = peek.version();
	StringRef text = peek.getMessage();
	CrustaceanMessage message{ at.version, at.sub, isForRecovery(peek.getTags()), toCrustacean(text) };
	peek.nextMessage();
	return message;
}
int64_t crustacean_cursor_reached(const CrustaceanBackupCursor* cursor) {
	return cursor->peek->version().version;
}
int64_t crustacean_cursor_known_committed(const CrustaceanBackupCursor* cursor) {
	return cursor->peek->getMinKnownCommittedVersion();
}
int64_t crustacean_arena_size(const Arena* arena) {
	return arena->getSize();
}
void crustacean_arena_drop(Arena* arena) {
	delete arena;
}

BackupContainerReference* crustacean_container_clone(const BackupContainerReference* container) {
	return new BackupContainerReference(*container);
}
void crustacean_container_drop(BackupContainerReference* container) {
	delete container;
}
CrustaceanOperation* crustacean_container_create_log(const BackupContainerReference* container,
                                                     int64_t begin,
                                                     int64_t end,
                                                     int32_t blockBytes,
                                                     uint16_t worker,
                                                     int32_t workers) {
	return toOperation(
	    guarded([&] { return (*container)->writeTaggedLogFile(begin, end, blockBytes, worker, workers); }));
}

void crustacean_backup_file_drop(BackupFileReference* file) {
	delete file;
}
Standalone<StringRef>* crustacean_backup_file_name(const BackupFileReference* file) {
	return new Standalone<StringRef>((*file)->getFileName());
}
int64_t crustacean_backup_file_size(const BackupFileReference* file) {
	return (*file)->size();
}
CrustaceanOperation* crustacean_backup_file_append(const BackupFileReference* file, CrustaceanKey contents) {
	return toOperation(guarded([&] { return (*file)->append(contents.first, contents.count); }));
}
CrustaceanOperation* crustacean_backup_file_finish(const BackupFileReference* file) {
	return toOperation(guarded([&] { return (*file)->finish(); }));
}
}
