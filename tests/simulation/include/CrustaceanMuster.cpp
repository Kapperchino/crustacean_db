#include "CrustaceanMuster.h"
#include "CrustaceanVacancy.h"
#include "fdbclient/SystemData.h"
#include "flow/genericactors.actor.h"

struct CrustaceanLabels {
	void* collected;
	void (*collect)(void* collected, CrustaceanKey);
};

struct CrustaceanNumbers {
	void* collected;
	void (*collect)(void* collected, int32_t);
};

namespace {

enum Region : int32_t { Primary, Remote };
enum Crew : int32_t { CommitProxies, GrvProxies, Resolvers };

EncryptionAtRestMode getEncryptionAtRest(const DatabaseConfiguration& configuration) {
	TraceEvent(SevDebug, "CREncryptionAtRestMode").detail("Mode", configuration.encryptionAtRestMode.toString());
	return configuration.encryptionAtRestMode;
}

std::string name(ClusterRecoveryEventType type) {
	return getRecoveryEventName(type);
}

CrustaceanKey toLabel(const Optional<Key>& label) {
	return label.present() ? toCrustacean(label.get()) : CrustaceanKey{ nullptr, 0 };
}

Optional<Key> fromLabel(CrustaceanKey label) {
	return label.first ? Optional<Key>(Key(toRef(label))) : Optional<Key>();
}

template <class Request, class Interface>
Future<Void> received(const RequestStream<Request>& stream,
                      const Request& request,
                      const Error& failure,
                      Optional<Interface>& member) {
	return map(transformErrors(
	               throwErrorOr(stream.getReplyUnlessFailedFor(
	                   request, SERVER_KNOBS->TLOG_TIMEOUT, SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY)),
	               failure),
	           [&member](const Interface& recruited) {
		           member = recruited;
		           return Void();
	           });
}

template <class Interface>
std::vector<Interface> complete(const std::vector<Optional<Interface>>& crew) {
	std::vector<Interface> members;
	members.reserve(crew.size());
	std::transform(crew.begin(), crew.end(), std::back_inserter(members), [](const Optional<Interface>& member) {
		return member.get();
	});
	return members;
}

} // namespace

void CrustaceanMusterYard::refuse(RecoveryStatus::RecoveryStatus status) const {
	if (status == RecoveryStatus::configuration_invalid) {
		TraceEvent(
		    SevWarn, name(ClusterRecoveryEventType::CLUSTER_RECOVERY_INVALID_CONFIG_EVENT_NAME).c_str(), recovery->dbgid)
		    .setMaxEventLength(11000)
		    .setMaxFieldLength(10000)
		    .detail("Conf", recovery->configuration.toString());
	}
	if (status == RecoveryStatus::configuration_never_created) {
		recovery->neverCreated = true;
	}
	TraceEvent(name(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(), recovery->dbgid)
	    .detail("StatusCode", status)
	    .detail("Status", RecoveryStatus::names[status])
	    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
}

void CrustaceanMusterYard::grant() const {
	const auto status = RecoveryStatus::recruiting_transaction_servers;
	TraceEvent(name(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(), recovery->dbgid)
	    .setMaxFieldLength(-1)
	    .detail("StatusCode", status)
	    .detail("Status", RecoveryStatus::names[status])
	    .detail("Conf", recovery->configuration.toString())
	    .detail("RequiredCommitProxies", 1)
	    .detail("RequiredGrvProxies", 1)
	    .detail("RequiredResolvers", 1)
	    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	auto& encryption = recovery->controllerData->encryptionAtRestMode;
	if (encryption.canBeSet()) {
		encryption.send(getEncryptionAtRest(recovery->configuration));
	}
}

Future<Void> CrustaceanMusterYard::place(int32_t routerTags) {
	const RecruitFromConfigurationRequest request(recovery->configuration, recovery->lastEpochEnd == 0, routerTags);
	auto info = makeReference<RecruitWorkersInfo>(request);
	info->dbgId = recovery->dbgid;
	return map(crustaceanRecruit(recovery->controllerData, info), [this, info](const Void&) {
		recruits = info->rep;
		return Void();
	});
}

void CrustaceanMusterYard::settle(const Optional<Key>& remote) {
	recovery->primaryDcId.clear();
	recovery->remoteDcIds.clear();
	if (recruits.dcId.present()) {
		recovery->primaryDcId.push_back(recruits.dcId);
	}
	if (remote.present()) {
		recovery->remoteDcIds.push_back(remote.get());
	}
	recovery->backupWorkers.swap(recruits.backupWorkers);
	recovery->primaryRecruitment = recruits;

	const auto status = RecoveryStatus::initializing_transaction_servers;
	TraceEvent(name(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(), recovery->dbgid)
	    .detail("StatusCode", status)
	    .detail("Status", RecoveryStatus::names[status])
	    .detail("CommitProxies", recruits.commitProxies.size())
	    .detail("GrvProxies", recruits.grvProxies.size())
	    .detail("TLogs", recruits.tLogs.size())
	    .detail("Resolvers", recruits.resolvers.size())
	    .detail("SatelliteTLogs", recruits.satelliteTLogs.size())
	    .detail("OldLogRouters", recruits.oldLogRouters.size())
	    .detail("StorageServers", recruits.storageServers.size())
	    .detail("BackupWorkers", recovery->backupWorkers.size())
	    .detail("PrimaryDcIds", recruits.dcId.present() ? printable(recruits.dcId) : std::string())
	    .detail("RemoteDcIds", remote.present() ? printable(remote) : std::string())
	    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	seedServers->clear();
}

Future<int64_t> CrustaceanMusterYard::seed(size_t candidate, Tag tag) {
	const WorkerInterface& worker = recruits.storageServers[candidate];
	TraceEvent(name(ClusterRecoveryEventType::CLUSTER_RECOVERY_SS_RECRUITMENT_EVENT_NAME).c_str(), recovery->dbgid)
	    .detail("CandidateWorker", worker.locality.toString());
	InitializeStorageRequest request;
	request.seedTag = tag;
	request.storeType = recovery->configuration.storageServerStoreType;
	request.reqId = deterministicRandom()->randomUniqueID();
	request.interfaceId = deterministicRandom()->randomUniqueID();
	request.initialClusterVersion = recovery->recoveryTransactionVersion;
	request.encryptMode = recovery->configuration.encryptionAtRestMode;
	return map(worker.storage.tryGetReply(request), [this](const ErrorOr<InitializeStorageReply>& reply) -> int64_t {
		if (reply.present()) {
			seedServers->push_back(reply.get().interf);
			return true;
		}
		if (!reply.isError(error_code_recruitment_failed) && !reply.isError(error_code_request_maybe_delivered)) {
			throw reply.getError();
		}
		CODE_PROBE(true, "initial storage recuitment loop failed to get new server");
		return false;
	});
}

void CrustaceanMusterYard::populate(std::map<Optional<Value>, int8_t> localities) {
	recovery->dcId_locality = std::move(localities);
	TraceEvent("ClusterRecoveryRecruitedInitialStorageServers", recovery->dbgid)
	    .detail("TargetCount", recovery->configuration.storageTeamSize)
	    .detail("Servers", describe(*seedServers));
}

size_t CrustaceanMusterYard::strength(int32_t crew) const {
	const size_t strengths[] = { recruits.commitProxies.size(), recruits.grvProxies.size(), recruits.resolvers.size() };
	return strengths[crew];
}

Future<Void> CrustaceanMusterYard::initialise(int32_t crew, size_t member) {
	constexpr decltype(&CrustaceanMusterYard::initialiseResolver) crews[] = { &CrustaceanMusterYard::initialiseCommitProxy,
		                                                                &CrustaceanMusterYard::initialiseGrvProxy,
		                                                                &CrustaceanMusterYard::initialiseResolver };
	return (this->*crews[crew])(member);
}

Future<Void> CrustaceanMusterYard::initialiseCommitProxy(size_t member) {
	commitProxies.resize(recruits.commitProxies.size());
	const WorkerInterface& worker = recruits.commitProxies[member];
	InitializeCommitProxyRequest request;
	request.master = recovery->masterInterface;
	request.masterLifetime = recovery->masterLifetime;
	request.recoveryCount = recovery->cstate.myDBState.recoveryCount + 1;
	request.recoveryTransactionVersion = recovery->recoveryTransactionVersion;
	request.firstProxy = member == 0;
	request.encryptMode = getEncryptionAtRest(recovery->configuration);
	request.commitProxyIndex = member;
	TraceEvent("CommitProxyReplies", recovery->dbgid)
	    .detail("WorkerID", worker.id())
	    .detail("RecoveryTxnVersion", recovery->recoveryTransactionVersion)
	    .detail("EncryptMode", request.encryptMode.toString())
	    .detail("FirstProxy", request.firstProxy ? "True" : "False")
	    .detail("CommitProxyIndex", request.commitProxyIndex);
	return received(worker.commitProxy, request, commit_proxy_failed(), commitProxies[member]);
}

Future<Void> CrustaceanMusterYard::initialiseGrvProxy(size_t member) {
	grvProxies.resize(recruits.grvProxies.size());
	const WorkerInterface& worker = recruits.grvProxies[member];
	InitializeGrvProxyRequest request;
	request.master = recovery->masterInterface;
	request.masterLifetime = recovery->masterLifetime;
	request.recoveryCount = recovery->cstate.myDBState.recoveryCount + 1;
	TraceEvent("GrvProxyReplies", recovery->dbgid).detail("WorkerID", worker.id());
	return received(worker.grvProxy, request, grv_proxy_failed(), grvProxies[member]);
}

Future<Void> CrustaceanMusterYard::initialiseResolver(size_t member) {
	resolvers.resize(recruits.resolvers.size());
	const WorkerInterface& worker = recruits.resolvers[member];
	InitializeResolverRequest request;
	request.masterLifetime = recovery->masterLifetime;
	request.recoveryCount = recovery->cstate.myDBState.recoveryCount + 1;
	request.commitProxyCount = recruits.commitProxies.size();
	request.resolverCount = recruits.resolvers.size();
	request.encryptMode = getEncryptionAtRest(recovery->configuration);
	TraceEvent("ResolverReplies", recovery->dbgid).detail("WorkerID", worker.id());
	return received(worker.resolver, request, resolver_failed(), resolvers[member]);
}

void CrustaceanMusterYard::install(int32_t crew) {
	switch (crew) {
	case CommitProxies:
		TraceEvent("CommitProxyInitializationComplete", recovery->dbgid).log();
		recovery->commitProxies = complete(commitProxies);
		break;
	case GrvProxies:
		TraceEvent("GrvProxyInitializationComplete", recovery->dbgid).log();
		recovery->grvProxies = complete(grvProxies);
		break;
	default:
		TraceEvent("ResolverInitializationComplete", recovery->dbgid).log();
		recovery->resolvers = complete(resolvers);
	}
}

Optional<Key> CrustaceanMusterYard::dataCenter(int32_t region) const {
	const Optional<Key> remote = recovery->remoteDcIds.empty() ? Optional<Key>() : recovery->remoteDcIds[0];
	return region == Primary ? recruits.dcId : remote;
}

void CrustaceanMusterYard::acquaint(int32_t region) {
	const Optional<Key> unknown = dataCenter(region);
	const int8_t locality = recovery->getNextLocality();
	Standalone<CommitTransactionRef> change;
	change.set(change.arena(), tagLocalityListKeyFor(unknown), tagLocalityListValue(locality));
	changes.push_back(change);
	recovery->dcId_locality[unknown] = locality;
	TraceEvent(SevWarn, region == Primary ? "UnknownPrimaryDCID" : "UnknownRemoteDCID", recovery->dbgid)
	    .detail(region == Primary ? "PrimaryId" : "RemoteId", unknown)
	    .detail("Loc", locality);
}

void CrustaceanMusterYard::recruitRemote(int32_t routers) {
	std::vector<UID> exclusions;
	const auto exclude = [&](const std::vector<WorkerInterface>& workers) {
		std::transform(workers.begin(), workers.end(), std::back_inserter(exclusions), [](const WorkerInterface& worker) {
			return worker.id();
		});
	};
	exclude(recruits.tLogs);
	exclude(recruits.satelliteTLogs);
	RecruitRemoteFromConfigurationRequest request(recovery->configuration, dataCenter(Remote), routers, exclusions);
	request.dbgId = recovery->dbgid;
	auto info = makeReference<RecruitRemoteWorkersInfo>(request);
	info->dbgId = recovery->dbgid;
	remoteWorkers = crustaceanRecruitRemote(recovery->controllerData, info);
}

Future<Void> CrustaceanMusterYard::beginEpoch() {
	const bool spans = recovery->configuration.usableRegions > 1;
	recovery->primaryLocality = spans ? recovery->dcId_locality[recruits.dcId] : tagLocalitySpecial;
	recovery->logSystem = Reference<ILogSystem>();
	const Future<Reference<ILogSystem>> begun =
	    oldLogSystem->newEpoch(recruits,
	                           remoteWorkers,
	                           recovery->configuration,
	                           recovery->cstate.myDBState.recoveryCount + 1,
	                           recovery->recoveryTransactionVersion,
	                           recovery->primaryLocality,
	                           spans ? recovery->dcId_locality[dataCenter(Remote)] : tagLocalitySpecial,
	                           recovery->allTags,
	                           recovery->recruitmentStalled);
	remoteWorkers = Never();
	return map(begun, [this](const Reference<ILogSystem>& logSystem) {
		recovery->logSystem = logSystem;
		return Void();
	});
}

Future<Void> CrustaceanMusterYard::inform() const {
	return success(brokenPromiseToNever(
	    recovery->masterInterface.updateRecoveryData.getReply(UpdateRecoveryDataRequest(recovery->recoveryTransactionVersion,
	                                                                                    recovery->lastEpochEnd,
	                                                                                    recovery->commitProxies,
	                                                                                    recovery->resolvers,
	                                                                                    recovery->versionEpoch,
	                                                                                    recovery->primaryLocality))));
}

extern "C" {

void crustacean_yard_drop(CrustaceanMusterYard* yard) {
	yard->delref();
}
int32_t crustacean_yard_plan(CrustaceanMusterYard* yard) {
	const DatabaseConfiguration& configuration = yard->recovery->configuration;
	return configuration.isValid() ? 2 : configuration.initialized ? 1 : 0;
}
int32_t crustacean_yard_has_logs(CrustaceanMusterYard* yard) {
	return !yard->recovery->cstate.prevDBState.tLogs.empty();
}
CrustaceanOutcome crustacean_yard_announce(CrustaceanMusterYard* yard, int32_t charter) {
	constexpr RecoveryStatus::RecoveryStatus refusals[] = { RecoveryStatus::configuration_never_created,
		                                                    RecoveryStatus::configuration_missing,
		                                                    RecoveryStatus::configuration_invalid };
	return attempted([&] {
		if (charter < std::size(refusals)) {
			yard->refuse(refusals[charter]);
		} else {
			yard->grant();
		}
	});
}
void crustacean_yard_router_tags(CrustaceanMusterYard* yard, CrustaceanNumbers numbers) {
	const auto& state = yard->recovery->cstate.prevDBState;
	numbers.collect(numbers.collected, state.logRouterTags);
	for (const auto& old : state.oldTLogData) {
		numbers.collect(numbers.collected, old.logRouterTags);
	}
}
CrustaceanOperation* crustacean_yard_place(CrustaceanMusterYard* yard, int32_t routerTags) {
	return toOperation(guarded([&] { return yard->place(routerTags); }));
}
CrustaceanKey crustacean_yard_primary(CrustaceanMusterYard* yard) {
	return toLabel(yard->recruits.dcId);
}
void crustacean_yard_regions(CrustaceanMusterYard* yard, CrustaceanLabels labels) {
	for (const auto& region : yard->recovery->configuration.regions) {
		labels.collect(labels.collected, toCrustacean(region.dcId));
	}
}
CrustaceanOutcome crustacean_yard_settle(CrustaceanMusterYard* yard, CrustaceanKey remote) {
	return attempted([&] { yard->settle(fromLabel(remote)); });
}
int64_t crustacean_yard_epoch_end(CrustaceanMusterYard* yard) {
	return yard->recovery->lastEpochEnd;
}
void crustacean_yard_storage(CrustaceanMusterYard* yard, CrustaceanLabels labels) {
	for (const auto& worker : yard->recruits.storageServers) {
		labels.collect(labels.collected, toLabel(worker.locality.dcId()));
	}
}
CrustaceanOperation* crustacean_yard_seed(CrustaceanMusterYard* yard, size_t candidate, int8_t locality, uint16_t id) {
	return toOperation(guarded([&] { return yard->seed(candidate, Tag(locality, id)); }));
}
CrustaceanOutcome crustacean_yard_populate(CrustaceanMusterYard* yard, const CrustaceanDomicile* domiciles, size_t count) {
	return attempted([&] {
		std::map<Optional<Value>, int8_t> localities;
		std::for_each(domiciles, domiciles + count, [&](const CrustaceanDomicile& domicile) {
			localities[fromLabel(domicile.dataCenter)] = domicile.locality;
		});
		yard->populate(std::move(localities));
	});
}
size_t crustacean_yard_strength(CrustaceanMusterYard* yard, int32_t crew) {
	return yard->strength(crew);
}
CrustaceanOperation* crustacean_yard_initialise(CrustaceanMusterYard* yard, int32_t crew, size_t member) {
	return toOperation(guarded([&] { return yard->initialise(crew, member); }));
}
CrustaceanOutcome crustacean_yard_install(CrustaceanMusterYard* yard, int32_t crew) {
	return attempted([&] { yard->install(crew); });
}
int32_t crustacean_yard_spans_regions(CrustaceanMusterYard* yard) {
	return yard->recovery->configuration.usableRegions > 1;
}
int32_t crustacean_yard_knows(CrustaceanMusterYard* yard, int32_t region) {
	return yard->recovery->dcId_locality.count(yard->dataCenter(region));
}
CrustaceanOutcome crustacean_yard_acquaint(CrustaceanMusterYard* yard, int32_t region) {
	return attempted([&] { yard->acquaint(region); });
}
int32_t crustacean_yard_logs(CrustaceanMusterYard* yard) {
	return yard->recruits.tLogs.size();
}
int32_t crustacean_yard_desired_routers(CrustaceanMusterYard* yard) {
	return yard->recovery->configuration.desiredLogRouterCount;
}
CrustaceanOutcome crustacean_yard_recruit_remote(CrustaceanMusterYard* yard, int32_t routers) {
	return attempted([&] { yard->recruitRemote(routers); });
}
CrustaceanOperation* crustacean_yard_begin_epoch(CrustaceanMusterYard* yard) {
	return toOperation(guarded([&] { return yard->beginEpoch(); }));
}
CrustaceanOperation* crustacean_yard_inform(CrustaceanMusterYard* yard) {
	return toOperation(guarded([&] { return yard->inform(); }));
}
}
