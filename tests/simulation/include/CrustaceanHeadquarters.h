#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

enum class CrustaceanHeadquartersCall : uint32_t {
	Failure,
	Database,
	Storage,
	BlobWorker,
	Registration,
	Workers,
	ClientWorkers,
	Ping,
	Master,
	Health,
	ServerInfo,
	Defeat,
	Greeting
};
enum class CrustaceanVacantRole : uint32_t { Storage, BlobWorker };

struct CrustaceanStatusPace {
	double interval, requestsPerSecond;
};
struct CrustaceanReplacementPace {
	double check, grace;
};
struct CrustaceanStatusServer;
struct CrustaceanHeadquarters;
struct CrustaceanLetterbox;
struct CrustaceanCandidate;
struct CrustaceanElections;

extern "C" {
uint64_t crustacean_status_server_hold(CrustaceanStatusServer*, const uint64_t controller[2], CrustaceanCompletion);
uint64_t crustacean_headquarters_hold(CrustaceanHeadquarters*, CrustaceanCompletion);
uint64_t crustacean_letterbox_hold(CrustaceanLetterbox*, const uint64_t controller[2], CrustaceanCompletion);
uint64_t crustacean_candidate_hold(CrustaceanCandidate*, CrustaceanCompletion);
uint64_t crustacean_elections_hold(CrustaceanElections*, CrustaceanCompletion);
}

struct CrustaceanStatusServer : NonCopyable {
	CrustaceanStatusServer(FutureStream<StatusRequest> requests,
	                     ClusterControllerData* self,
	                     const ServerCoordinators& coordinators,
	                     const ConfigBroadcaster* broadcaster)
	  : requests(requests), self(self), coordinators(coordinators), broadcaster(broadcaster) {}

	FutureStream<StatusRequest> requests;
	ClusterControllerData* const self;
	const ServerCoordinators coordinators;
	const ConfigBroadcaster* const broadcaster;
	Optional<StatusRequest> next;
	std::vector<StatusRequest> batch;
	ErrorOr<StatusReply> result;
};

extern "C" {
void crustacean_status_server_drop(CrustaceanStatusServer* desk) {
	delete desk;
}
CrustaceanStatusPace crustacean_status_server_pace(CrustaceanStatusServer*) {
	return { SERVER_KNOBS->STATUS_MIN_TIME_BETWEEN_REQUESTS, SERVER_KNOBS->MAX_STATUS_REQUESTS_PER_SECOND };
}
CrustaceanOperation* crustacean_status_server_request(CrustaceanStatusServer* desk) {
	return new CrustaceanIncoming<StatusRequest>(desk->requests, desk->next);
}
void crustacean_status_server_count_first(CrustaceanStatusServer* desk) {
	++desk->self->statusRequests;
}
void crustacean_status_server_accept(CrustaceanStatusServer* desk) {
	desk->batch.push_back(std::exchange(desk->next, {}).get());
}
int32_t crustacean_status_server_is_waiting(CrustaceanStatusServer* desk) {
	return desk->requests.isReady();
}
void crustacean_status_server_take(CrustaceanStatusServer* desk) {
	desk->next = desk->requests.pop();
}
void crustacean_status_server_refuse(CrustaceanStatusServer* desk) {
	TraceEvent(SevWarnAlways, "TooManyStatusRequests").suppressFor(1.0).detail("BatchSize", desk->batch.size());
	std::exchange(desk->next, {}).get().reply.sendError(server_overloaded());
}
size_t crustacean_status_server_accepted(CrustaceanStatusServer* desk) {
	return desk->batch.size();
}
CrustaceanOperation* crustacean_status_server_survey(CrustaceanStatusServer* desk) {
	return awaited(guarded([&]() -> Future<Void> {
		ClusterControllerData* self = desk->self;
		std::vector<WorkerDetails> workers;
		std::vector<ProcessIssues> issues;
		for (const auto& [id, worker] : self->id_worker) {
			workers.push_back(worker.details);
			if (worker.issues.size()) {
				issues.emplace_back(worker.details.interf.address(), worker.issues);
			}
		}
		std::vector<NetworkAddress> incompatible;
		auto& connections = self->db.incompatibleConnections;
		for (auto connection = connections.begin(); connection != connections.end();) {
			if (connection->second < now()) {
				connection = connections.erase(connection);
			} else {
				incompatible.push_back(connection->first);
				++connection;
			}
		}
		return map(errorOr(clusterGetStatus(self->db.serverInfo,
		                                    self->cx,
		                                    workers,
		                                    issues,
		                                    self->storageStatusInfos,
		                                    &self->db.clientStatus,
		                                    desk->coordinators,
		                                    incompatible,
		                                    self->datacenterVersionDifference,
		                                    desk->broadcaster,
		                                    self->db.metaclusterRegistration,
		                                    self->db.metaclusterMetrics)),
		           [desk](const ErrorOr<StatusReply>& result) {
			           if (result.isError() && result.getError().code() == error_code_actor_cancelled) {
				           throw result.getError();
			           }
			           desk->result = result;
			           return Void();
		           });
	}));
}
void crustacean_status_server_answer_last(CrustaceanStatusServer* desk) {
	const StatusRequest request = desk->batch.back();
	if (desk->result.isError()) {
		request.reply.sendError(desk->result.getError());
	} else {
		request.reply.send(desk->result.get());
	}
	desk->batch.pop_back();
}
void crustacean_status_server_report_failure(CrustaceanStatusServer*, CrustaceanOutcome fault) {
	TraceEvent(SevError, "StatusServerError").error(toError(fault));
}
}

struct CrustaceanHeadquarters : NonCopyable {
	CrustaceanHeadquarters(const ClusterControllerFullInterface& interf,
	                       const Future<Void>& defeat,
	                       const ServerCoordinators& coordinators,
	                       const LocalityData& locality,
	                       ConfigDBType configDBType,
	                       const Reference<AsyncVar<Optional<UID>>>& clusterId)
	  : interf(interf), defeat(defeat), coordinators(coordinators), configDBType(configDBType),
	    self(interf, locality, coordinators, clusterId),
	    pingDelay(delay(SERVER_KNOBS->WORKER_COORDINATION_PING_DELAY)),
	    error(errorOr(actorCollection(self.addActor.getFuture()))) {
		if (configDBType != ConfigDBType::DISABLED) {
			broadcaster = ConfigBroadcaster(coordinators, configDBType, crustaceanPreviousCoordinators(self.db.db));
		}
	}

	ConfigBroadcaster* currentBroadcaster() {
		return configDBType == ConfigDBType::DISABLED ? nullptr : &broadcaster;
	}

	const ClusterControllerFullInterface interf;
	const Future<Void> defeat;
	const ServerCoordinators coordinators;
	const ConfigDBType configDBType;
	ClusterControllerData self;
	Future<Void> pingDelay;
	uint64_t step = 0;
	Future<ErrorOr<Void>> error;
	ConfigBroadcaster broadcaster;
	Optional<OpenDatabaseRequest> database;
	Optional<RecruitStorageRequest> storage;
	Optional<RecruitBlobWorkerRequest> blobWorker;
	Optional<RegisterWorkerRequest> registration;
	Optional<GetWorkersRequest> workers;
	Optional<GetClientWorkersRequest> clientWorkers;
	Optional<RegisterMasterRequest> master;
	Optional<UpdateWorkerHealthRequest> health;
	Optional<GetServerDBInfoRequest> serverInfo;
	Optional<ReplyPromise<Void>> greeting;
};

template <class Request>
CrustaceanOperation* headquartersNext(const RequestStream<Request>& stream, Optional<Request>& slot) {
	return new CrustaceanIncoming<Request>(stream.getFuture(), slot);
}
template <class Request>
Request headquartersTaken(Optional<Request>& slot) {
	return std::exchange(slot, Optional<Request>()).get();
}

extern "C" {
void crustacean_headquarters_drop(CrustaceanHeadquarters* office) {
	delete office;
}
void crustacean_headquarters_open(CrustaceanHeadquarters* office) {
	ClusterControllerData* self = &office->self;
	const ClusterControllerFullInterface& interf = office->interf;
	PromiseStream<Future<Void>>& actors = self->addActor;
	actors.send(keepEncryptKeyProxy(self));
	actors.send(watchDatabase(self, &self->db, office->coordinators));
	actors.send(self->updateWorkerList.init(self->db.db));
	actors.send(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		const uint64_t id[2] = { self->id.first(), self->id.second() };
		return crustacean_status_server_hold(
		    new CrustaceanStatusServer(interf.clientInterface.databaseStatus.getFuture(),
		                             self,
		                             office->coordinators,
		                             office->currentBroadcaster()),
		    id,
		    completion);
	}));
	actors.send(keepTime(self));
	actors.send(watchClasses(self));
	actors.send(watchLatencyBands(self));
	actors.send(watchStorageServers(self));
	actors.send(watchSettings(self));
	actors.send(followDesiredDatacenters(self));
	actors.send(followProposedDatacenters(self));
	actors.send(trackLag(self));
	actors.send(answerAppeals(self, interf));
	actors.send(receiveAudits(self, interf));
	actors.send(keepDataDistributor(self));
	actors.send(keepRatekeeper(self));
	actors.send(keepBlobManager(self));
	actors.send(watchGranules(self));
	actors.send(keepBlobMigrator(self));
	actors.send(watchRestores(self));
	actors.send(keepConsistencyScan(self));
	actors.send(keepCensus(self));
	actors.send(broadcastInfo(self));
	actors.send(settleIdentity(self));
	actors.send(answerEnquiries(self, interf));
	actors.send(self->clusterControllerMetrics.traceCounters("ClusterControllerMetrics",
	                                                         self->id,
	                                                         SERVER_KNOBS->STORAGE_LOGGING_DELAY,
	                                                         self->id.toString() + "/ClusterControllerMetrics"));
	actors.send(traceRole(Role::CLUSTER_CONTROLLER, interf.id()));
	if (SERVER_KNOBS->CC_ENABLE_WORKER_HEALTH_MONITOR) {
		actors.send(watchWorkerHealth(self));
		actors.send(watchRemoteHealth(self));
	}
}
CrustaceanOperation* crustacean_headquarters_listen(CrustaceanHeadquarters* office, CrustaceanHeadquartersCall call) {
	const ClusterControllerFullInterface& interf = office->interf;
	switch (call) {
	case CrustaceanHeadquartersCall::Failure:
		return awaited(success(office->error));
	case CrustaceanHeadquartersCall::Database:
		return headquartersNext(interf.clientInterface.openDatabase, office->database);
	case CrustaceanHeadquartersCall::Storage:
		return headquartersNext(interf.recruitStorage, office->storage);
	case CrustaceanHeadquartersCall::BlobWorker:
		return headquartersNext(interf.recruitBlobWorker, office->blobWorker);
	case CrustaceanHeadquartersCall::Registration:
		return headquartersNext(interf.registerWorker, office->registration);
	case CrustaceanHeadquartersCall::Workers:
		return headquartersNext(interf.getWorkers, office->workers);
	case CrustaceanHeadquartersCall::ClientWorkers:
		return headquartersNext(interf.clientInterface.getClientWorkers, office->clientWorkers);
	case CrustaceanHeadquartersCall::Ping:
		return awaited(office->pingDelay);
	case CrustaceanHeadquartersCall::Master:
		return headquartersNext(interf.registerMaster, office->master);
	case CrustaceanHeadquartersCall::Health:
		return headquartersNext(interf.updateWorkerHealth, office->health);
	case CrustaceanHeadquartersCall::ServerInfo:
		return headquartersNext(interf.getServerDBInfo, office->serverInfo);
	case CrustaceanHeadquartersCall::Defeat:
		return awaited(office->defeat);
	case CrustaceanHeadquartersCall::Greeting:
		return headquartersNext(interf.clientInterface.ping, office->greeting);
	}
	UNREACHABLE();
}
CrustaceanOutcome crustacean_headquarters_failure(CrustaceanHeadquarters* office) {
	return attempted([&] {
		if (office->error.get().isError()) {
			throw office->error.get().getError();
		}
	});
}
void crustacean_headquarters_end(CrustaceanHeadquarters* office, uint32_t replaced) {
	endRole(Role::CLUSTER_CONTROLLER, office->interf.id(), replaced ? "Leader Replaced" : "Stop Received Signal", true);
}
void crustacean_headquarters_end_failed(CrustaceanHeadquarters* office, CrustaceanOutcome fault) {
	endRole(Role::CLUSTER_CONTROLLER, office->interf.id(), "Stop Received Error", false, toError(fault));
}
void crustacean_headquarters_open_database(CrustaceanHeadquarters* office) {
	++office->self.openDatabaseRequests;
	office->self.addActor.send(openDatabase(&office->self.db, headquartersTaken(office->database)));
}
void crustacean_headquarters_register_worker(CrustaceanHeadquarters* office) {
	++office->self.registerWorkerRequests;
	office->self.addActor.send(registerWorker(headquartersTaken(office->registration),
	                                          &office->self,
	                                          office->coordinators.ccr->getConnectionString(),
	                                          office->currentBroadcaster()));
}
void crustacean_headquarters_list_workers(CrustaceanHeadquarters* office) {
	ClusterControllerData& self = office->self;
	const GetWorkersRequest request = headquartersTaken(office->workers);
	const bool skipsExcluded = request.flags & GetWorkersRequest::NON_EXCLUDED_PROCESSES_ONLY;
	const bool testersOnly = request.flags & GetWorkersRequest::TESTER_CLASS_ONLY;
	++self.getWorkersRequests;
	std::vector<WorkerDetails> workers;
	for (const auto& [id, worker] : self.id_worker) {
		const WorkerDetails& details = worker.details;
		const bool isExcluded = skipsExcluded && self.db.config.isExcludedServer(details.interf.addresses(),
		                                                                         details.interf.locality);
		if (!isExcluded && (!testersOnly || details.processClass.classType() == ProcessClass::TesterClass)) {
			workers.push_back(details);
		}
	}
	request.reply.send(workers);
}
void crustacean_headquarters_list_client_workers(CrustaceanHeadquarters* office) {
	++office->self.getClientWorkersRequests;
	std::vector<ClientWorkerInterface> workers;
	for (const auto& [id, worker] : office->self.id_worker) {
		if (worker.details.processClass.classType() != ProcessClass::TesterClass) {
			workers.push_back(worker.details.interf.clientInterface);
		}
	}
	headquartersTaken(office->clientWorkers).reply.send(workers);
}
void crustacean_headquarters_ping_workers(CrustaceanHeadquarters* office) {
	const CoordinationPingMessage message(office->self.id, office->step++);
	for (const auto& [id, worker] : office->self.id_worker) {
		worker.details.interf.coordinationPing.send(message);
	}
	office->pingDelay = delay(SERVER_KNOBS->WORKER_COORDINATION_PING_DELAY);
	TraceEvent("CoordinationPingSent", office->self.id).detail("TimeStep", message.timeStep);
}
void crustacean_headquarters_register_master(CrustaceanHeadquarters* office) {
	++office->self.registerMasterRequests;
	registerMaster(&office->self, headquartersTaken(office->master));
}
void crustacean_headquarters_record_health(CrustaceanHeadquarters* office) {
	const UpdateWorkerHealthRequest request = headquartersTaken(office->health);
	if (SERVER_KNOBS->CC_ENABLE_WORKER_HEALTH_MONITOR) {
		recordWorkerHealth(&office->self, request);
	}
}
void crustacean_headquarters_send_server_info(CrustaceanHeadquarters* office) {
	office->self.addActor.send(getServerInfo(&office->self.db, headquartersTaken(office->serverInfo)));
}
void crustacean_headquarters_greet(CrustaceanHeadquarters* office) {
	headquartersTaken(office->greeting).send(Void());
}
int32_t crustacean_headquarters_knows_classes(CrustaceanHeadquarters* office) {
	return office->self.gotProcessClasses;
}
int32_t crustacean_headquarters_is_critical(CrustaceanHeadquarters* office, CrustaceanVacantRole vacancy) {
	return vacancy == CrustaceanVacantRole::Storage && office->storage.get().criticalRecruitment;
}
CrustaceanOutcome crustacean_headquarters_fill(CrustaceanHeadquarters* office, CrustaceanVacantRole vacancy) {
	return attempted([&] {
		if (vacancy == CrustaceanVacantRole::Storage) {
			const WorkerDetails worker = office->self.getStorageWorker(office->storage.get());
			RecruitStorageReply reply;
			reply.worker = worker.interf;
			reply.processClass = worker.processClass;
			headquartersTaken(office->storage).reply.send(reply);
		} else {
			const WorkerDetails worker = office->self.getBlobWorker(office->blobWorker.get());
			RecruitBlobWorkerReply reply;
			reply.worker = worker.interf;
			reply.processClass = worker.processClass;
			headquartersTaken(office->blobWorker).reply.send(reply);
		}
	});
}
void crustacean_headquarters_postpone(CrustaceanHeadquarters* office,
                                      CrustaceanVacantRole vacancy,
                                      CrustaceanOutcome fault) {
	ClusterControllerData& self = office->self;
	const double deadline = now() + SERVER_KNOBS->RECRUITMENT_TIMEOUT;
	if (vacancy == CrustaceanVacantRole::Storage) {
		const RecruitStorageRequest request = headquartersTaken(office->storage);
		self.outstandingStorageRequests.emplace_back(request, deadline);
		TraceEvent(SevWarn, "RecruitStorageNotAvailable", self.id)
		    .error(toError(fault))
		    .detail("IsCriticalRecruitment", request.criticalRecruitment);
	} else {
		self.outstandingBlobWorkerRequests.emplace_back(headquartersTaken(office->blobWorker), deadline);
		TraceEvent(SevWarn, "RecruitBlobWorkerNotAvailable", self.id).error(toError(fault));
	}
}
void crustacean_headquarters_report_unfilled(CrustaceanHeadquarters* office,
                                             CrustaceanVacantRole vacancy,
                                             CrustaceanOutcome fault) {
	const char* event =
	    vacancy == CrustaceanVacantRole::Storage ? "RecruitStorageError" : "RecruitBlobWorkerError";
	TraceEvent(SevError, event, office->self.id).error(toError(fault));
}
}

struct CrustaceanLetterbox : NonCopyable {
	explicit CrustaceanLetterbox(const ClusterControllerFullInterface& interf) : interf(interf) {}

	const ClusterControllerFullInterface interf;
};

extern "C" {
void crustacean_letterbox_drop(CrustaceanLetterbox* letterbox) {
	delete letterbox;
}
int32_t crustacean_letterbox_is_waiting(CrustaceanLetterbox* letterbox) {
	return letterbox->interf.hasMessage();
}
CrustaceanReplacementPace crustacean_letterbox_pace(CrustaceanLetterbox*) {
	return { SERVER_KNOBS->REPLACE_INTERFACE_CHECK_DELAY, SERVER_KNOBS->REPLACE_INTERFACE_DELAY };
}
}

struct CrustaceanCandidate : NonCopyable {
	CrustaceanCandidate(const ServerCoordinators& coordinators,
	                    const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>>& throne,
	                    const Reference<AsyncVar<ClusterControllerPriorityInfo>>& priority,
	                    const LocalityData& locality,
	                    ConfigDBType configDBType,
	                    const Reference<AsyncVar<Optional<UID>>>& clusterId)
	  : coordinators(coordinators), throne(throne), priority(priority), locality(locality),
	    configDBType(configDBType), clusterId(clusterId) {}

	const ServerCoordinators coordinators;
	const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> throne;
	const Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	const LocalityData locality;
	const ConfigDBType configDBType;
	const Reference<AsyncVar<Optional<UID>>> clusterId;
	ClusterControllerFullInterface interf;
	Future<Void> defeat;
	Future<Void> replacement;
};

extern "C" {
void crustacean_candidate_drop(CrustaceanCandidate* candidate) {
	delete candidate;
}
void crustacean_candidate_stand(CrustaceanCandidate* candidate, uint32_t isProven) {
	candidate->interf = ClusterControllerFullInterface();
	candidate->interf.initEndpoints();
	candidate->defeat = tryBecomeLeader(
	    candidate->coordinators, candidate->interf, candidate->throne, isProven != 0, candidate->priority);
	const uint64_t id[2] = { candidate->interf.id().first(), candidate->interf.id().second() };
	candidate->replacement = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_letterbox_hold(new CrustaceanLetterbox(candidate->interf), id, completion);
	});
}
int32_t crustacean_candidate_is_elected(CrustaceanCandidate* candidate) {
	const auto& leader = candidate->throne->get();
	return leader.present() && leader.get() == candidate->interf;
}
CrustaceanOperation* crustacean_candidate_throne_change(CrustaceanCandidate* candidate) {
	return awaited(candidate->throne->onChange());
}
CrustaceanOperation* crustacean_candidate_defeat(CrustaceanCandidate* candidate) {
	return awaited(candidate->defeat);
}
CrustaceanOperation* crustacean_candidate_replacement(CrustaceanCandidate* candidate) {
	return awaited(candidate->replacement);
}
int32_t crustacean_candidate_is_replaced(CrustaceanCandidate* candidate) {
	return candidate->replacement.isReady();
}
void crustacean_candidate_take_office(CrustaceanCandidate* candidate) {
	candidate->replacement = Future<Void>();
	startRole(Role::CLUSTER_CONTROLLER, candidate->interf.id(), UID());
}
CrustaceanOperation* crustacean_candidate_rule(CrustaceanCandidate* candidate) {
	return awaited(guarded([&]() -> Future<Void> {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_headquarters_hold(new CrustaceanHeadquarters(candidate->interf,
			                                                               candidate->defeat,
			                                                               candidate->coordinators,
			                                                               candidate->locality,
			                                                               candidate->configDBType,
			                                                               candidate->clusterId),
			                                    completion);
		});
	}));
}
void crustacean_candidate_report_reign_end(CrustaceanCandidate* candidate, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	const bool isExpected =
	    error.code() == error_code_actor_cancelled || error.code() == error_code_coordinators_changed;
	endRole(Role::CLUSTER_CONTROLLER, candidate->interf.id(), "Error", isExpected, error);
}
void crustacean_candidate_report_candidacy_end(CrustaceanCandidate* candidate, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	TraceEvent(error.code() == error_code_coordinators_changed ? SevInfo : SevError,
	           "ClusterControllerCandidateError",
	           candidate->interf.id())
	    .error(error);
}
}

struct CrustaceanElections : NonCopyable {
	CrustaceanElections(const Reference<IClusterConnectionRecord>& record,
	                    const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>>& throne,
	                    const Reference<AsyncVar<ClusterControllerPriorityInfo>>& priority,
	                    const LocalityData& locality,
	                    ConfigDBType configDBType,
	                    const Reference<AsyncVar<Optional<UID>>>& clusterId)
	  : record(record), throne(throne), priority(priority), locality(locality), configDBType(configDBType),
	    clusterId(clusterId) {}

	const Reference<IClusterConnectionRecord> record;
	const Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> throne;
	const Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	const LocalityData locality;
	const ConfigDBType configDBType;
	const Reference<AsyncVar<Optional<UID>>> clusterId;
};

extern "C" {
void crustacean_elections_drop(CrustaceanElections* elections) {
	delete elections;
}
CrustaceanOutcome crustacean_elections_election(CrustaceanElections* elections) {
	return attempted([&]() -> CrustaceanOperation* {
		const ServerCoordinators coordinators(elections->record, elections->configDBType);
		return awaited(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_candidate_hold(new CrustaceanCandidate(coordinators,
			                                                         elections->throne,
			                                                         elections->priority,
			                                                         elections->locality,
			                                                         elections->configDBType,
			                                                         elections->clusterId),
			                                 completion);
		}));
	});
}
}

Future<Void> clusterController(
    Reference<IClusterConnectionRecord> const& record,
    Reference<AsyncVar<Optional<ClusterControllerFullInterface>>> const& throne,
    Reference<AsyncVar<ClusterControllerPriorityInfo>> const& priority,
    LocalityData const& locality,
    ConfigDBType const& configDBType,
    Reference<AsyncVar<Optional<UID>>> const& clusterId) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_elections_hold(
		    new CrustaceanElections(record, throne, priority, locality, configDBType, clusterId), completion);
	});
}
