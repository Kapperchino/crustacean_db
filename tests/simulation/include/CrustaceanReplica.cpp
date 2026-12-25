#include "CrustaceanReplica.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbrpc/simulator.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

void logErrorWorker(Reference<ReadYourWritesTransaction> tr, Key keyErrors, std::string message);
Future<Void> crustaceanCompareSites(Database const& source, Database const& copy, Key const& tag);

extern "C" CrustaceanTaskBucket crustacean_task_workshop_bucket(CrustaceanTaskWorkshop* workshop);

static Database toDatabase(DatabaseContext* database) {
	return Database(Reference<DatabaseContext>::addRef(database));
}

CrustaceanTaskBucket describeReplica(DatabaseBackupAgent* agent) {
	CrustaceanTaskWorkshop workshop{ agent->taskBucket, agent->futureBucket };
	return crustacean_task_workshop_bucket(&workshop);
}
Future<UID> toJob(const Future<Value>& job) {
	return map(job, [](const Value& job) { return BinaryReader::fromStringRef<UID>(job, Unversioned()); });
}
Future<BackupAgentBase::EnumState> toBackupState(const Future<int64_t>& state) {
	return map(state, [](int64_t state) { return BackupAgentBase::EnumState(state); });
}
Future<std::string> toText(const Future<Value>& text) {
	return map(text, [](const Value& text) { return text.toString(); });
}

extern "C" {
CrustaceanReplicaKnobs crustacean_replica_knobs() {
	return { CLIENT_KNOBS->BACKUP_RANGE_TIMEOUT,
		     CLIENT_KNOBS->COPY_LOG_TASK_DURATION_NANOS,
		     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
		     CLIENT_KNOBS->BACKUP_LOCK_BYTES,
		     CLIENT_KNOBS->BACKUP_SHARD_TASK_LIMIT,
		     CLIENT_KNOBS->BACKUP_LOG_WRITE_BATCH_MAX_SIZE,
		     CLIENT_KNOBS->BACKUP_MAP_KEY_LOWER_LIMIT,
		     CLIENT_KNOBS->BACKUP_MAP_KEY_UPPER_LIMIT,
		     CLIENT_KNOBS->BACKUP_BLOCK_SIZE,
		     CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		     CLIENT_KNOBS->COPY_LOG_BLOCK_SIZE,
		     CLIENT_KNOBS->COPY_LOG_BLOCKS_PER_TASK,
		     g_network->isSimulated() ? CLIENT_KNOBS->BACKUP_SIM_COPY_LOG_RANGES : 0,
		     CLIENT_KNOBS->COPY_LOG_PREFETCH_BLOCKS,
		     CLIENT_KNOBS->COPY_LOG_READ_AHEAD_BYTES,
		     CLIENT_KNOBS->BACKUP_COPY_TASKS,
		     CLIENT_KNOBS->BACKUP_VERSION_DELAY,
		     CLIENT_KNOBS->CORE_VERSIONSPERSECOND,
		     CLIENT_KNOBS->TOO_MANY,
		     uint32_t(CLIENT_KNOBS->TASKBUCKET_MAX_PRIORITY) };
}
int64_t crustacean_replica_row_bytes() {
	return CLIENT_KNOBS->VALUE_SIZE_LIMIT + CLIENT_KNOBS->SYSTEM_KEY_SIZE_LIMIT;
}
DatabaseContext* crustacean_replica_source(CrustaceanTaskWorkshop* workshop) {
	return workshop->bucket->src.getPtr();
}
int32_t crustacean_replica_heeds_crowding() {
	return !g_network->isSimulated() ||
	       (isBuggifyEnabled(BuggifyType::General) && !g_simulator->speedUpSimulation);
}
DatabaseBackupAgent* crustacean_replica_agent(DatabaseContext* source) {
	return new DatabaseBackupAgent(toDatabase(source));
}
void crustacean_replica_agent_drop(DatabaseBackupAgent* agent) {
	delete agent;
}
Standalone<StringRef>* crustacean_replica_name(CrustaceanOutcome outcome) {
	return new Standalone<StringRef>(StringRef(std::string(toError(outcome).name())));
}
CrustaceanOutcome crustacean_replica_note_error(CrustaceanBackupTransaction* transaction,
                                                CrustaceanKey key,
                                                CrustaceanKey message) {
	return attempted([&] { logErrorWorker(toReadYourWrites(transaction), toRef(key), toRef(message).toString()); });
}
CrustaceanOperation* crustacean_replica_compare_sites(DatabaseContext* source,
                                                      DatabaseContext* copy,
                                                      CrustaceanKey tag) {
	return toOperation(
	    guarded([&] { return crustaceanCompareSites(toDatabase(source), toDatabase(copy), toRef(tag)); }));
}
}
