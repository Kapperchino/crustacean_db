#include "CrustaceanBackupTool.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/ClusterConnectionFile.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/S3BlobStore.h"
#include "fdbclient/json_spirit/json_spirit_writer_template.h"
#include "fdbclient/versions.h"
#include "flow/ApiVersion.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

extern "C" CrustaceanTaskBucket crustacean_task_workshop_bucket(CrustaceanTaskWorkshop* workshop);

template <class Agency>
static CrustaceanTaskBucket describeAgent(const Agency& agent) {
	CrustaceanTaskWorkshop workshop{ agent.taskBucket, agent.futureBucket };
	return crustacean_task_workshop_bucket(&workshop);
}
static Database shared(DatabaseContext* database) {
	return Database(Reference<DatabaseContext>::addRef(database));
}
static Standalone<StringRef>* told(const std::string& text) {
	return new Standalone<StringRef>(StringRef(text));
}
static Optional<std::string> proxyOf(const CrustaceanBackupPlace& place) {
	return place.proxy.count ? Optional<std::string>(toRef(*place.proxy.first).toString()) : Optional<std::string>();
}
static Optional<std::string> keyFileOf(const CrustaceanBackupPlace& place) {
	return place.keyFile.count ? Optional<std::string>(toRef(*place.keyFile.first).toString())
	                           : Optional<std::string>();
}

enum class CrustaceanToolSecret : int32_t { Certificates, Authorities, Password, Key, Peers };

static FDBNetworkOptions::Option toNetworkOption(CrustaceanToolSecret secret) {
	switch (secret) {
	case CrustaceanToolSecret::Certificates:
		return FDBNetworkOptions::TLS_CERT_PATH;
	case CrustaceanToolSecret::Authorities:
		return FDBNetworkOptions::TLS_CA_PATH;
	case CrustaceanToolSecret::Password:
		return FDBNetworkOptions::TLS_PASSWORD;
	case CrustaceanToolSecret::Key:
		return FDBNetworkOptions::TLS_KEY_PATH;
	case CrustaceanToolSecret::Peers:
		return FDBNetworkOptions::TLS_VERIFY_PEERS;
	}
	UNREACHABLE();
}

extern "C" {
CrustaceanProxyUid crustacean_tool_agent_id() {
	return toCrustacean(nondeterministicRandom()->randomUniqueID());
}
CrustaceanToolKnobs crustacean_tool_knobs() {
	return { CLIENT_KNOBS->BACKUP_DEFAULT_SNAPSHOT_INTERVAL_SEC,
		     int64_t(CLIENT_KNOBS->CORE_VERSIONSPERSECOND),
		     CLIENT_KNOBS->BACKUP_TASKS_PER_AGENT,
		     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
		     CLIENT_KNOBS->BACKUP_STATUS_DELAY,
		     CLIENT_KNOBS->BACKUP_STATUS_JITTER,
		     CLIENT_KNOBS->BACKUP_AGGREGATE_POLL_RATE,
		     CLIENT_KNOBS->BACKUP_AGGREGATE_POLL_RATE_UPDATE_INTERVAL,
		     CLIENT_KNOBS->MIN_CLEANUP_SECONDS,
		     int64_t(CLIENT_KNOBS->CORE_VERSIONSPERSECOND),
		     CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		     CLIENT_KNOBS->TOO_MANY };
}
Standalone<StringRef>* crustacean_tool_time_format() {
	return told(BackupAgentBase::timeFormat());
}
void crustacean_tool_trace(CrustaceanToolDesk* desk) {
	if (desk->traces) {
		openTraceFile(
		    {}, TRACE_DEFAULT_ROLL_SIZE, TRACE_DEFAULT_MAX_LOGS_SIZE, desk->traceDirectory, "trace", desk->traceGroup);
	}
}
CrustaceanOutcome crustacean_tool_connect(CrustaceanKey path) {
	return attempted([&] {
		return Database::createDatabase(toRef(path).toString(), ApiVersion::LATEST_VERSION).getReference().extractPtr();
	});
}
DatabaseContext* crustacean_tool_join(CrustaceanToolDesk* desk, CrustaceanKey path, Standalone<StringRef>** reason) {
	auto resolved = ClusterConnectionFile::lookupClusterFileName(toRef(path).toString());
	Reference<ClusterConnectionFile> file;
	try {
		file = makeReference<ClusterConnectionFile>(resolved.first);
	} catch (Error& error) {
		*reason = told(ClusterConnectionFile::getErrorString(resolved, error) + "\n");
		return nullptr;
	}
	try {
		return Database::createDatabase(file, ApiVersion::LATEST_VERSION, IsInternal::True, desk->localities)
		    .getReference()
		    .extractPtr();
	} catch (Error& error) {
		*reason = told(format(
		    "ERROR: %s\nERROR: Unable to connect to cluster from `%s'\n", error.what(), file->getLocation().c_str()));
		return nullptr;
	}
}
CrustaceanOutcome crustacean_tool_protect(CrustaceanToolSecret secret, CrustaceanKey value) {
	return attempted([&] { setNetworkOption(toNetworkOption(secret), toRef(value)); });
}
CrustaceanTaskBucket crustacean_tool_files() {
	return describeAgent(FileBackupAgent());
}
CrustaceanTaskBucket crustacean_tool_mirror(DatabaseContext* source) {
	return describeAgent(DatabaseBackupAgent(shared(source)));
}
CrustaceanOutcome crustacean_tool_open(CrustaceanBackupPlace place) {
	return attempted([&] {
		return static_cast<BackupContainerFileSystem*>(
		    IBackupContainer::openContainer(toRef(place.url).toString(), proxyOf(place), keyFileOf(place))
		        .extractPtr());
	});
}
Standalone<StringRef>* crustacean_tool_opening_error() {
	return told(IBackupContainer::lastOpenError);
}
CrustaceanOperation* crustacean_tool_create(BackupContainerFileSystem* container) {
	return toOperation(guarded([&] { return container->create(); }));
}
CrustaceanOperation* crustacean_tool_delete(BackupContainerFileSystem* container, int* deleted) {
	return toOperation(guarded([&] { return container->deleteContainer(deleted); }));
}
CrustaceanOperation* crustacean_tool_list(CrustaceanBackupPlace place) {
	return toOperation(guarded([&] {
		return map(IBackupContainer::listContainers(toRef(place.url).toString(), proxyOf(place)),
		           [](const std::vector<std::string>& containers) {
			           std::string listed;
			           for (const std::string& container : containers) {
				           listed += container + "\n";
			           }
			           return Standalone<StringRef>(StringRef(listed));
		           });
	}));
}
CrustaceanOutcome crustacean_tool_address(DatabaseContext* database) {
	return attempted([&] {
		return told(database->getConnectionRecord()->getConnectionString().determineLocalSourceIP().toString());
	});
}
CrustaceanToolVitals crustacean_tool_vitals() {
	return { getProcessorTimeThread(),
		     getProcessorTimeProcess(),
		     int64_t(getMemoryUsage()),
		     int64_t(getResidentMemoryUsage()),
		     CLIENT_KNOBS->BACKUP_TASKS_PER_AGENT,
		     ::getpid() };
}
Standalone<StringRef>* crustacean_tool_version() {
	return told(FDB_VT_VERSION);
}
Standalone<StringRef>* crustacean_tool_locality(DatabaseContext* database) {
	return told(
	    json_spirit::write_string(json_spirit::mValue(database->clientLocality.toJSON<json_spirit::mObject>())));
}
CrustaceanToolRequests crustacean_tool_requests() {
	const S3BlobStoreEndpoint::Stats& stats = S3BlobStoreEndpoint::s_stats;
	return { stats.requests_failed, stats.requests_successful, stats.bytes_sent };
}
}
