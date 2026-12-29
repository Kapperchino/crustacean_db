#pragma once
#include "CrustaceanChore.h"

struct CrustaceanLeaderWatch;
struct CrustaceanSubstitute;
struct CrustaceanProcess;

enum class CrustaceanLeaderNews : uint32_t { Leader, Database, Failure, Timeout };
enum class CrustaceanProcessAmbition : uint32_t { Never, Reluctant, Willing };

struct CrustaceanCandidacyDelay {
	double least, most;
};

extern "C" {
uint64_t crustacean_leader_watch_hold(CrustaceanLeaderWatch*, const uint64_t worker[2], CrustaceanCompletion);
uint64_t crustacean_substitute_hold(CrustaceanSubstitute*, const uint64_t worker[2], CrustaceanCompletion);
uint64_t crustacean_process_hold(CrustaceanProcess*, CrustaceanCompletion);
uint64_t crustacean_worker_tolerate_missing_files(CrustaceanOperation* coordinator, CrustaceanCompletion);
}

struct CrustaceanLeaderWatch : NonCopyable {
	CrustaceanLeaderWatch(const Reference<IClusterConnectionRecord>& record, const Reference<AsyncVar<Value>>& result)
	  : record(record), result(result), info(record) {}

	const LeaderInfo& leader() const { return answer.get().get(); }

	const Reference<IClusterConnectionRecord> record;
	const Reference<AsyncVar<Value>> result;
	MonitorLeaderInfo info;
	ElectionResultRequest request;
	std::vector<LeaderElectionRegInterface> coordinators;
	ErrorOr<Optional<LeaderInfo>> answer;
};

extern "C" {
void crustacean_leader_watch_drop(CrustaceanLeaderWatch* watch) {
	delete watch;
}
size_t crustacean_leader_watch_gather(CrustaceanLeaderWatch* watch) {
	const ClusterConnectionString connection = watch->info.intermediateConnRecord->getConnectionString();
	watch->request = ElectionResultRequest();
	watch->coordinators.clear();
	for (const auto& hostname : connection.hostnames) {
		watch->coordinators.push_back(LeaderElectionRegInterface(hostname));
	}
	for (const auto& address : connection.coords) {
		watch->coordinators.push_back(LeaderElectionRegInterface(address));
	}
	deterministicRandom()->randomShuffle(watch->coordinators);
	watch->request.key = connection.clusterKey();
	watch->request.hostnames = connection.hostnames;
	watch->request.coordinators = connection.coords;
	return watch->coordinators.size();
}
CrustaceanOperation* crustacean_leader_watch_ask(CrustaceanLeaderWatch* watch, size_t coordinator) {
	const LeaderElectionRegInterface& interf = watch->coordinators[coordinator];
	watch->request.reply = ReplyPromise<Optional<LeaderInfo>>();
	return awaited(store(watch->answer,
	                     interf.hostname.present()
	                         ? tryGetReplyFromHostname(
	                               watch->request, interf.hostname.get(), WLTOKEN_LEADERELECTIONREG_ELECTIONRESULT)
	                         : interf.electionResult.tryGetReply(watch->request)));
}
int32_t crustacean_leader_watch_answer(CrustaceanLeaderWatch* watch) {
	return !watch->answer.present() ? 0 : !watch->answer.get().present() ? 1 : watch->leader().forward ? 2 : 3;
}
void crustacean_leader_watch_follow(CrustaceanLeaderWatch* watch) {
	watch->info.intermediateConnRecord =
	    watch->record->makeIntermediateRecord(ClusterConnectionString(watch->leader().serializedInfo.toString()));
}
int32_t crustacean_leader_watch_is_original(CrustaceanLeaderWatch* watch) {
	return watch->record == watch->info.intermediateConnRecord;
}
int32_t crustacean_leader_watch_has_connected(CrustaceanLeaderWatch* watch) {
	return watch->info.hasConnected;
}
void crustacean_leader_watch_report_wrong_file(CrustaceanLeaderWatch* watch) {
	TraceEvent(SevWarnAlways, "IncorrectClusterFileContentsAtConnection")
	    .detail("ClusterFile", watch->record->toString())
	    .detail("StoredConnectionString", watch->record->getConnectionString().toString())
	    .detail("CurrentConnectionString", watch->info.intermediateConnRecord->getConnectionString().toString());
}
CrustaceanOperation* crustacean_leader_watch_keep_record(CrustaceanLeaderWatch* watch) {
	return awaited(
	    watch->record->setAndPersistConnectionString(watch->info.intermediateConnRecord->getConnectionString()));
}
void crustacean_leader_watch_adopt_record(CrustaceanLeaderWatch* watch) {
	watch->info.intermediateConnRecord = watch->record;
}
void crustacean_leader_watch_adopt_leader(CrustaceanLeaderWatch* watch) {
	const LeaderInfo& leader = watch->leader();
	watch->info.hasConnected = true;
	watch->record->notifyConnected();
	watch->request.knownLeader = leader.changeID;
	const ClusterControllerPriorityInfo priority = leader.getPriorityInfo();
	const bool isFit = priority.dcFitness == ClusterControllerPriorityInfo::FitnessPrimary ||
	                   priority.dcFitness == ClusterControllerPriorityInfo::FitnessPreferred ||
	                   priority.dcFitness == ClusterControllerPriorityInfo::FitnessUnknown;
	watch->result->set(leader.serializedInfo.size() && !priority.isExcluded && isFit ? leader.serializedInfo
	                                                                                 : Value());
}
double crustacean_leader_watch_reconnection_delay(CrustaceanLeaderWatch*) {
	return CLIENT_KNOBS->COORDINATOR_RECONNECTION_DELAY;
}
}

static Future<Void> monitorLeaderWithDelayedCandidacyImpl(
    Reference<IClusterConnectionRecord> const& record,
    Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> const& leader) {
	LeaderDeserializer<ClusterControllerFullInterface> deserializer;
	auto serialized = makeReference<AsyncVar<Value>>();
	const uint64_t nobody[2] = { 0, 0 };
	Future<Void> watch = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_leader_watch_hold(new CrustaceanLeaderWatch(record, serialized), nobody, completion);
	});
	return watch || deserializer(serialized, leader);
}

struct CrustaceanSubstitute : NonCopyable {
	CrustaceanSubstitute(const Reference<IClusterConnectionRecord>& record,
	                     const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>>& leader,
	                     const Reference<AsyncVar<ClusterControllerPriorityInfo>>& priority,
	                     const LocalityData& locality,
	                     const Reference<AsyncVar<ServerDBInfo>>& db,
	                     ConfigDBType configDBType,
	                     const Reference<AsyncVar<Optional<UID>>>& clusterId)
	  : record(record), leader(leader), priority(priority), locality(locality), db(db), configDBType(configDBType),
	    clusterId(clusterId), monitor(monitorLeaderWithDelayedCandidacyImpl(record, leader)) {}

	Endpoint leaderEndpoint() const { return leader->get().get().registerWorker.getEndpoint(); }

	const Reference<IClusterConnectionRecord> record;
	const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> leader;
	const Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	const LocalityData locality;
	const Reference<AsyncVar<ServerDBInfo>> db;
	const ConfigDBType configDBType;
	const Reference<AsyncVar<Optional<UID>>> clusterId;
	Future<Void> monitor;
	Future<Void> timeout;
};

extern "C" {
void crustacean_substitute_drop(CrustaceanSubstitute* substitute) {
	delete substitute;
}
int32_t crustacean_substitute_has_leader(CrustaceanSubstitute* substitute) {
	const auto& leader = substitute->leader->get();
	return leader.present() && substitute->db->get().clusterInterface == leader.get() &&
	       IFailureMonitor::failureMonitor().getState(substitute->leaderEndpoint()).isAvailable();
}
int32_t crustacean_substitute_is_limited(CrustaceanSubstitute* substitute) {
	return substitute->timeout.isValid();
}
void crustacean_substitute_be_patient(CrustaceanSubstitute* substitute) {
	substitute->timeout = Future<Void>();
}
CrustaceanCandidacyDelay crustacean_substitute_delay(CrustaceanSubstitute*) {
	return { SERVER_KNOBS->MIN_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS,
		     SERVER_KNOBS->MAX_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS };
}
void crustacean_substitute_lose_patience_in(CrustaceanSubstitute* substitute, double seconds) {
	substitute->timeout = delay(seconds);
}
CrustaceanOperation* crustacean_substitute_listen(CrustaceanSubstitute* substitute, CrustaceanLeaderNews news) {
	switch (news) {
	case CrustaceanLeaderNews::Leader:
		return awaited(substitute->leader->onChange());
	case CrustaceanLeaderNews::Database:
		return awaited(substitute->db->onChange());
	case CrustaceanLeaderNews::Failure:
		return awaited(substitute->leader->get().present()
		                   ? IFailureMonitor::failureMonitor().onStateChanged(substitute->leaderEndpoint())
		                   : Never());
	case CrustaceanLeaderNews::Timeout:
		return awaited(substitute->timeout.isValid() ? substitute->timeout : Never());
	}
	UNREACHABLE();
}
void crustacean_substitute_stop_watching(CrustaceanSubstitute* substitute) {
	substitute->monitor.cancel();
}
CrustaceanOperation* crustacean_substitute_stand(CrustaceanSubstitute* substitute) {
	return awaited(clusterController(substitute->record,
	                                 substitute->leader,
	                                 substitute->priority,
	                                 substitute->locality,
	                                 substitute->configDBType,
	                                 substitute->clusterId));
}
}

static Future<Void> monitorLeaderWithDelayedCandidacy(
    Reference<IClusterConnectionRecord> record,
    Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> leader,
    Reference<AsyncVar<ClusterControllerPriorityInfo>> priority,
    LocalityData locality,
    Reference<AsyncVar<ServerDBInfo>> db,
    ConfigDBType configDBType,
    Reference<AsyncVar<Optional<UID>>> clusterId) {
	const uint64_t nobody[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_substitute_hold(
		    new CrustaceanSubstitute(record, leader, priority, locality, db, configDBType, clusterId),
		    nobody,
		    completion);
	});
}

Future<Void> extractClusterInterface(Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> const& in,
                                     Reference<AsyncVar<Optional<ClusterInterface>>> const& out) {
	auto publish = [in, out]() {
		out->set(in->get().present() ? Optional<ClusterInterface>(in->get().get().clientInterface)
		                             : Optional<ClusterInterface>());
		return true;
	};
	publish();
	return crustaceanRounds([in]() { return in->onChange(); }, publish);
}

static Future<Void> fileNotFoundToNever(Future<Void> coordinator) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_tolerate_missing_files(awaited(coordinator), completion);
	});
}

class CrustaceanFirstConnection final : public CrustaceanChore {
public:
	explicit CrustaceanFirstConnection(Reference<AsyncVar<Optional<ClusterInterface>> const> cluster)
	  : cluster(cluster), warning(map(delay(5), [](Void) {
		    if (!g_network->isSimulated()) {
			    fprintf(stderr, "Warning: FDBD has not joined the cluster after 5 seconds.\n");
			    fprintf(stderr,
			            "  Check configuration and availability using the 'status' command with the fdbcli\n");
		    }
		    return Void();
	    })) {}

	CrustaceanOperation* listen(size_t call) override {
		const auto& known = cluster->get();
		return awaited(call == 1 ? cluster->onChange()
		               : known.present()
		                   ? IFailureMonitor::failureMonitor().onStateEqual(known.get().openDatabase.getEndpoint(),
		                                                                    FailureStatus(false))
		                   : Never());
	}
	bool answer(size_t call) override {
		const bool hasJoined = call == 0;
		if (hasJoined) {
			printf("FDBD joined cluster.\n");
			TraceEvent("FDBDConnected").log();
		}
		return !hasJoined;
	}

private:
	const Reference<AsyncVar<Optional<ClusterInterface>> const> cluster;
	const Future<Void> warning;
};

static Future<Void> printOnFirstConnected(Reference<AsyncVar<Optional<ClusterInterface>> const> cluster) {
	return crustaceanServe(new CrustaceanFirstConnection(cluster), 2);
}

static Future<Void> monitorAndWriteCCPriorityInfo(std::string path,
                                                  Reference<AsyncVar<ClusterControllerPriorityInfo>> priority) {
	return crustaceanRounds([priority]() { return priority->onChange(); },
	                        [path, priority]() {
		                        atomicReplace(path, crustaceanWorkerWritePriority(priority->get()), false);
		                        return true;
	                        });
}

static Future<Void> serveProtocolInfo() {
	PublicRequestStream<ProtocolInfoRequest> requests(
	    PeerCompatibilityPolicy{ RequirePeer::AtLeast, ProtocolVersion::withStableInterfaces() });
	requests.makeWellKnownEndpoint(WLTOKEN_PROTOCOL_INFO, TaskPriority::DefaultEndpoint);
	return crustaceanCounter(requests.getFuture(), [requests](const ProtocolInfoRequest& request) {
		request.reply.send(ProtocolInfoReply{ g_network->protocolVersion() });
	});
}

class CrustaceanProcessDesk final : public CrustaceanChore {
public:
	CrustaceanProcessDesk() {
		process.getInterface.makeWellKnownEndpoint(WLTOKEN_PROCESS, TaskPriority::DefaultEndpoint);
	}

	CrustaceanOperation* listen(size_t call) override {
		return call == 0
		           ? static_cast<CrustaceanOperation*>(new CrustaceanIncoming<GetProcessInterfaceRequest>(
		                 process.getInterface.getFuture(), introduction))
		           : new CrustaceanIncoming<ActorLineageRequest>(process.actorLineage.getFuture(), lineage);
	}
	bool answer(size_t call) override {
		if (call == 0) {
			std::exchange(introduction, {}).get().reply.send(process);
		} else {
			const ActorLineageRequest request = std::exchange(lineage, {}).get();
			request.reply.send(ActorLineageReply{ sampled(request) });
		}
		return true;
	}

private:
	static std::vector<SerializedSample> sampled(const ActorLineageRequest& request) {
		SampleCollection collection;
		std::vector<SerializedSample> samples;
		for (const auto& sample : collection->get(request.timeStart, request.timeEnd)) {
			SerializedSample serialized{ .time = sample->time };
			for (const auto& [state, data] : sample->data) {
				if (state >= request.waitStateStart && state <= request.waitStateEnd) {
					serialized.data[state] = std::string(data.first, data.second);
				}
			}
			samples.push_back(std::move(serialized));
		}
		return samples;
	}

	ProcessInterface process;
	Optional<GetProcessInterfaceRequest> introduction;
	Optional<ActorLineageRequest> lineage;
};

static Future<Void> serveProcess() {
	return crustaceanServe(new CrustaceanProcessDesk(), 2);
}

struct CrustaceanProcess {
	Reference<IClusterConnectionRecord> record;
	LocalityData localities;
	ProcessClass processClass;
	std::string dataFolder;
	std::string coordinationFolder;
	int64_t memoryLimit;
	std::string metricsConnection;
	std::string metricsPrefix;
	int64_t memoryProfileThreshold;
	std::string whitelist;
	std::string configurationPath;
	std::map<std::string, std::string> manualKnobs;
	ConfigDBType configDBType;
	bool consistencyCheckUrgentMode;

	std::vector<Future<Void>> actors;
	Reference<ConfigNode> configNode;
	Reference<LocalConfiguration> localConfiguration;
	ConfigBroadcastInterface broadcast;
	UID id;
	Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> leader;
	Reference<AsyncVar<Optional<ClusterInterface>>> cluster;
	Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	Reference<AsyncVar<ServerDBInfo>> db;
	Reference<AsyncVar<Optional<UID>>> clusterId;
	Future<Void> firstConnection;
};

extern "C" {
void crustacean_process_drop(CrustaceanProcess* process) {
	delete process;
}
CrustaceanOutcome crustacean_process_prepare(CrustaceanProcess* process) {
	return attempted([&] {
		const bool isConfigured = process->configDBType != ConfigDBType::DISABLED;
		if (isConfigured) {
			process->localConfiguration = makeReference<LocalConfiguration>(process->dataFolder,
			                                                                process->configurationPath,
			                                                                process->manualKnobs,
			                                                                IsTest(g_network->isSimulated()));
		}
		getCurrentLineage()->modify(&RoleLineage::role) = ProcessClass::Worker;
		if (isConfigured) {
			process->configNode = makeReference<ConfigNode>(process->dataFolder);
		}
		process->actors.push_back(serveProtocolInfo());
		process->actors.push_back(serveProcess());
	});
}
CrustaceanOutcome crustacean_process_begin(CrustaceanProcess* process) {
	return attempted([&] {
		const ServerCoordinators coordinators(process->record, process->configDBType);
		if (g_network->isSimulated()) {
			process->whitelist = ",, random_path,  /bin/snap_create.sh,,";
		}
		TraceEvent("StartingFDBD")
		    .detail("ZoneID", process->localities.zoneId())
		    .detail("MachineId", process->localities.machineId())
		    .detail("DiskPath", process->dataFolder)
		    .detail("CoordPath", process->coordinationFolder)
		    .detail("WhiteListBinPath", process->whitelist)
		    .detail("ConfigDBType", process->configDBType);
		process->broadcast = ConfigBroadcastInterface();
		if (process->coordinationFolder.size()) {
			process->actors.push_back(fileNotFoundToNever(coordinationServer(
			    process->coordinationFolder, process->record, process->configNode, process->broadcast)));
		}
	});
}
CrustaceanOperation* crustacean_process_lock_folder(CrustaceanProcess* process) {
	return awaited(guarded([&]() -> Future<Void> {
		return map(createAndLockProcessIdFile(process->dataFolder), [process](const UID& id) {
			process->id = id;
			process->localities.set(LocalityData::keyProcessId, id.toString());
			return Void();
		});
	}));
}
CrustaceanOperation* crustacean_process_check_software(CrustaceanProcess* process) {
	return awaited(guarded([&]() -> Future<Void> {
		return testAndUpdateSoftwareVersionCompatibility(process->dataFolder, process->id);
	}));
}
CrustaceanOperation* crustacean_process_configuration(CrustaceanProcess* process) {
	return process->configDBType == ConfigDBType::DISABLED
	           ? nullptr
	           : awaited(guarded([&]() -> Future<Void> { return process->localConfiguration->initialize(); }));
}
CrustaceanOutcome crustacean_process_introduce(CrustaceanProcess* process) {
	return attempted([&] {
		const std::string fitnessPath = joinPath(process->dataFolder, "fitness");
		process->leader = makeReference<AsyncVar<Optional<ClusterControllerFullInterface>>>();
		process->cluster = makeReference<AsyncVar<Optional<ClusterInterface>>>();
		process->priority = makeReference<AsyncVar<ClusterControllerPriorityInfo>>(
		    getCCPriorityInfo(fitnessPath, process->processClass));
		ServerDBInfo info;
		info.myLocality = process->localities;
		process->db = makeReference<AsyncVar<ServerDBInfo>>(info);
		process->clusterId = makeReference<AsyncVar<Optional<UID>>>(
		    readClusterId(joinPath(process->dataFolder, clusterIdFilename)));
		TraceEvent("MyLocality").detail("Locality", process->db->get().myLocality.toString());
		process->actors.push_back(reportErrors(monitorAndWriteCCPriorityInfo(fitnessPath, process->priority),
		                                       "MonitorAndWriteCCPriorityInfo"));
	});
}
CrustaceanProcessAmbition crustacean_process_ambition(CrustaceanProcess* process) {
	const auto fitness = process->processClass.machineClassFitness(ProcessClass::ClusterController);
	return fitness == ProcessClass::NeverAssign ? CrustaceanProcessAmbition::Never
	       : fitness == ProcessClass::WorstFit && SERVER_KNOBS->MAX_DELAY_CC_WORST_FIT_CANDIDACY_SECONDS > 0
	           ? CrustaceanProcessAmbition::Reluctant
	           : CrustaceanProcessAmbition::Willing;
}
void crustacean_process_watch_leader(CrustaceanProcess* process, CrustaceanProcessAmbition ambition) {
	Future<Void> watch;
	switch (ambition) {
	case CrustaceanProcessAmbition::Never:
		watch = monitorLeader(process->record, process->leader);
		break;
	case CrustaceanProcessAmbition::Reluctant:
		watch = monitorLeaderWithDelayedCandidacy(process->record,
		                                          process->leader,
		                                          process->priority,
		                                          process->localities,
		                                          process->db,
		                                          process->configDBType,
		                                          process->clusterId);
		break;
	case CrustaceanProcessAmbition::Willing:
		watch = clusterController(process->record,
		                          process->leader,
		                          process->priority,
		                          process->localities,
		                          process->configDBType,
		                          process->clusterId);
		break;
	}
	process->actors.push_back(reportErrors(watch, "ClusterController"));
}
CrustaceanOutcome crustacean_process_serve(CrustaceanProcess* process) {
	return attempted([&] {
		process->actors.push_back(
		    reportErrors(extractClusterInterface(process->leader, process->cluster), "ExtractClusterInterface"));
		process->actors.push_back(reportErrorsExcept(workerServer(process->record,
		                                                          process->leader,
		                                                          process->localities,
		                                                          process->priority,
		                                                          process->processClass,
		                                                          process->dataFolder,
		                                                          process->memoryLimit,
		                                                          process->metricsConnection,
		                                                          process->metricsPrefix,
		                                                          process->memoryProfileThreshold,
		                                                          process->coordinationFolder,
		                                                          process->whitelist,
		                                                          process->db,
		                                                          process->broadcast,
		                                                          process->configNode,
		                                                          process->localConfiguration,
		                                                          process->clusterId,
		                                                          process->consistencyCheckUrgentMode),
		                                             "WorkerServer",
		                                             UID(),
		                                             &normalWorkerErrors()));
		process->firstConnection = reportErrors(printOnFirstConnected(process->cluster), "ClusterFirstConnectedError");
	});
}
CrustaceanOperation* crustacean_process_work(CrustaceanProcess* process) {
	return awaited(quorum(process->actors, 1));
}
void crustacean_process_dismiss(CrustaceanProcess* process) {
	for (Future<Void> actor : process->actors) {
		actor.cancel();
	}
}
CrustaceanOutcome crustacean_process_explained(CrustaceanProcess*, CrustaceanOutcome fault) {
	return failed(checkIOTimeout(toError(fault)));
}
void crustacean_process_report_zombie(CrustaceanProcess*, CrustaceanOutcome fault) {
	TraceEvent(g_network->isSimulated() ? SevWarnAlways : SevError, "ZombieProcess").error(toError(fault));
}
}

Future<Void> fdbd(Reference<IClusterConnectionRecord> const& record,
                  LocalityData const& localities,
                  ProcessClass const& processClass,
                  std::string const& dataFolder,
                  std::string const& coordinationFolder,
                  int64_t const& memoryLimit,
                  std::string const& metricsConnection,
                  std::string const& metricsPrefix,
                  int64_t const& memoryProfileThreshold,
                  std::string const& whitelist,
                  std::string const& configurationPath,
                  std::map<std::string, std::string> const& manualKnobs,
                  ConfigDBType const& configDBType,
                  bool const& consistencyCheckUrgentMode) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_process_hold(new CrustaceanProcess{ record,
		                                                      localities,
		                                                      processClass,
		                                                      dataFolder,
		                                                      coordinationFolder,
		                                                      memoryLimit,
		                                                      metricsConnection,
		                                                      metricsPrefix,
		                                                      memoryProfileThreshold,
		                                                      whitelist,
		                                                      configurationPath,
		                                                      manualKnobs,
		                                                      configDBType,
		                                                      consistencyCheckUrgentMode },
		                               completion);
	});
}
