#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanRecruitment.h"
#include "CrustaceanRegistration.h"

void checkOutstandingRequests(ClusterControllerData* self);

enum class CrustaceanGreeting : uint32_t { Welcome, Again };
struct CrustaceanAllegiance {
	uint64_t worker[2], cluster[2];
	int32_t isWorkerKnown, isClusterKnown, isTester;
};
struct CrustaceanEnrolmentApplication {
	CrustaceanRecord record, known;
	int32_t isKnown;
};
struct CrustaceanEnrolmentArrival {
	CrustaceanReignArrival arrival;
	int32_t isStanding;
};

struct CrustaceanEnrolment : NonCopyable {
	CrustaceanEnrolment(const RegisterWorkerRequest& request,
	                    ClusterControllerData* self,
	                    const ClusterConnectionString& connection,
	                    ConfigBroadcaster* broadcaster)
	  : request(request), self(self), connection(connection), broadcaster(broadcaster),
	    processClass(request.processClass), priority(request.priorityInfo) {}

	RegisterWorkerRequest request;
	ClusterControllerData* const self;
	ClusterConnectionString connection;
	ConfigBroadcaster* const broadcaster;
	Future<std::vector<NetworkAddress>> coordinators;
	ProcessClass processClass;
	ClusterControllerPriorityInfo priority;

	const WorkerInterface& worker() const { return request.wi; }
	Optional<Key> process() const { return worker().locality.processId(); }
	auto known() const { return self->id_worker.find(process()); }

	bool isCoordinator() const {
		const auto listed = [this](const NetworkAddress& address) {
			return std::count(coordinators.get().begin(), coordinators.get().end(), address) > 0;
		};
		return listed(worker().address()) ||
		       (worker().secondaryAddress().present() && listed(worker().secondaryAddress().get()));
	}

	void refuse() {
		TraceEvent(g_network->isSimulated() ? SevWarnAlways : SevError, "WorkerBelongsToExistingCluster", self->id)
		    .detail("WorkerClusterId", request.clusterId)
		    .detail("ClusterControllerClusterId", self->clusterId->get())
		    .detail("WorkerId", worker().id())
		    .detail("ProcessId", process());
		request.reply.sendError(invalid_cluster_id());
	}

	CrustaceanEnrolmentApplication application() const {
		const auto entry = known();
		const bool isKnown = entry != self->id_worker.end();
		return { crustaceanRecord(worker().id(), request.generation),
			     isKnown ? crustaceanRecord(entry->second.details.interf.id(), entry->second.gen) : CrustaceanRecord{},
			     isKnown };
	}

	void notePeers() const {
		for (const auto& peer : request.incompatiblePeers) {
			self->db.incompatibleConnections[peer] = now() + SERVER_KNOBS->INCOMPATIBLE_PEERS_LOGGING_INTERVAL;
		}
		self->removedDBInfoEndpoints.erase(worker().updateServerDBInfo.getEndpoint());
	}

	void greet(CrustaceanGreeting greeting) const {
		switch (greeting) {
		case CrustaceanGreeting::Welcome:
			TraceEvent("ClusterControllerActualWorkers", self->id)
			    .detail("WorkerId", worker().id())
			    .detail("ProcessId", process())
			    .detail("ZoneId", worker().locality.zoneId())
			    .detail("DataHall", worker().locality.dataHallId())
			    .detail("PClass", request.processClass.toString())
			    .detail("Workers", self->id_worker.size())
			    .detail("RecoveredDiskFiles", request.recoveredDiskFiles);
			break;
		case CrustaceanGreeting::Again:
			TraceEvent("ClusterControllerWorkerAlreadyRegistered", self->id)
			    .suppressFor(1.0)
			    .detail("WorkerId", worker().id())
			    .detail("ProcessId", process())
			    .detail("ZoneId", worker().locality.zoneId())
			    .detail("DataHall", worker().locality.dataHallId())
			    .detail("PClass", request.processClass.toString())
			    .detail("Workers", self->id_worker.size())
			    .detail("Degraded", request.degraded)
			    .detail("RecoveredDiskFiles", request.recoveredDiskFiles);
		}
	}

	void awaitRecruits() const {
		self->goodRecruitmentTime = lowPriorityDelay(SERVER_KNOBS->WAIT_FOR_GOOD_RECRUITMENT_DELAY);
		self->goodRemoteRecruitmentTime = lowPriorityDelay(SERVER_KNOBS->WAIT_FOR_GOOD_REMOTE_RECRUITMENT_DELAY);
	}

	void appraise() {
		processClass = crustaceanClass(*self, request);
		priority.processClassFitness = processClass.machineClassFitness(ProcessClass::ClusterController);
		priority.dcFitness = crustaceanProximity(*self, request).orDefault(priority.dcFitness);
	}

	void noteExclusion() {
		if (self->gotFullyRecoveredConfig) {
			priority.isExcluded =
			    self->db.fullyRecoveredConfig.isExcludedServer(worker().addresses(), worker().locality);
		}
	}

	void enter() const {
		self->id_worker[process()] = WorkerInfo(crustaceanAttend(worker(), processClass, self),
		                                        request.reply,
		                                        request.generation,
		                                        worker(),
		                                        request.initialClass,
		                                        processClass,
		                                        priority,
		                                        request.degraded,
		                                        request.recoveredDiskFiles,
		                                        request.issues);
		if (!self->masterProcessId.present() &&
		    process() == self->db.serverInfo->get().master.locality.processId()) {
			self->masterProcessId = process();
		}
	}

	void renew() const {
		WorkerInfo& info = known()->second;
		if (!info.reply.isSet()) {
			info.reply.send(Never());
		}
		info.reply = request.reply;
		info.details.processClass = processClass;
		info.priorityInfo = priority;
		info.initialClass = request.initialClass;
		info.details.degraded = request.degraded;
		info.details.recoveredDiskFiles = request.recoveredDiskFiles;
		info.gen = request.generation;
		info.issues = request.issues;
	}

	void replaceInterface() const {
		WorkerInfo& info = known()->second;
		self->removedDBInfoEndpoints.insert(info.details.interf.updateServerDBInfo.getEndpoint());
		info.details.interf = worker();
		info.watcher.cancel();
		info.watcher = crustaceanAttend(worker(), processClass, self);
	}

	void followKnobs() const {
		if (broadcaster != nullptr && request.lastSeenKnobVersion.present() && request.knobConfigClassSet.present()) {
			self->addActor.send(broadcaster->registerNode(request.configBroadcastInterface,
			                                              request.lastSeenKnobVersion.get(),
			                                              request.knobConfigClassSet.get(),
			                                              known()->second.watcher,
			                                              isCoordinator()));
		}
	}

	void publish() const {
		self->updateDBInfoEndpoints.insert(worker().updateServerDBInfo.getEndpoint());
		self->updateDBInfo.trigger();
	}

	bool isStanding(CrustaceanOffice office) const {
		switch (office) {
		case CrustaceanOffice::Ratekeeper:
			return request.ratekeeperInterf.present();
		case CrustaceanOffice::DataDistributor:
			return request.distributorInterf.present();
		case CrustaceanOffice::BlobManager:
			return self->db.blobGranulesEnabled.get() && request.blobManagerInterf.present();
		case CrustaceanOffice::BlobMigrator:
			return request.blobMigratorInterf.present() && self->db.blobRestoreEnabled.get();
		case CrustaceanOffice::EncryptKeyProxy:
			return self->db.config.encryptionAtRestMode.isEncryptionEnabled() &&
			       request.encryptKeyProxyInterf.present();
		case CrustaceanOffice::ConsistencyScan:
			return request.consistencyScanInterf.present();
		}
		UNREACHABLE();
	}

	template <class Visit>
	void visit(CrustaceanOffice office, Visit visit) const {
		const ServerDBInfo& info = self->db.serverInfo->get();
		switch (office) {
		case CrustaceanOffice::Ratekeeper:
			return visit(RatekeeperSingleton(info.ratekeeper),
			             RatekeeperSingleton(request.ratekeeperInterf),
			             self->recruitingRatekeeperID);
		case CrustaceanOffice::DataDistributor:
			return visit(DataDistributorSingleton(info.distributor),
			             DataDistributorSingleton(request.distributorInterf),
			             self->recruitingDistributorID);
		case CrustaceanOffice::BlobManager:
			return visit(BlobManagerSingleton(info.blobManager),
			             BlobManagerSingleton(request.blobManagerInterf),
			             self->recruitingBlobManagerID);
		case CrustaceanOffice::BlobMigrator:
			return visit(BlobMigratorSingleton(info.blobMigrator),
			             BlobMigratorSingleton(request.blobMigratorInterf),
			             self->recruitingBlobMigratorID);
		case CrustaceanOffice::EncryptKeyProxy:
			return visit(EncryptKeyProxySingleton(info.client.encryptKeyProxy),
			             EncryptKeyProxySingleton(request.encryptKeyProxyInterf),
			             self->recruitingEncryptKeyProxyID);
		case CrustaceanOffice::ConsistencyScan:
			return visit(ConsistencyScanSingleton(info.consistencyScan),
			             ConsistencyScanSingleton(request.consistencyScanInterf),
			             self->recruitingConsistencyScanID);
		}
	}

	CrustaceanEnrolmentArrival arrival(CrustaceanOffice office) const {
		CrustaceanEnrolmentArrival found{};
		if (isStanding(office)) {
			visit(office, [&](const auto& current, const auto& registering, const Optional<UID>& recruit) {
				const auto incumbent = current.isPresent() ? current.getInterface().id() : Optional<UID>();
				found = { crustaceanArrival(
					          *self, worker().locality, registering.getInterface().id(), recruit, incumbent),
					      true };
			});
		}
		return found;
	}

	template <class Singleton>
	void reportHalt(const char* prefix, const Singleton& halted, const Optional<UID>& recruit) const {
		const std::string label = halted.getRole().abbreviation;
		TraceEvent((prefix + halted.getRole().roleName).c_str(), self->id)
		    .detail(label + "ID", halted.getInterface().id())
		    .detail("DcID", printable(self->clusterControllerDcId))
		    .detail("ReqDcID", printable(worker().locality.dcId()))
		    .detail("Recruiting" + label + "ID", recruit.orDefault(UID()));
	}

	void turnAway(CrustaceanOffice office) const {
		visit(office, [&](const auto&, const auto& registering, const Optional<UID>& recruit) {
			reportHalt("CCHaltRegistering", registering, recruit);
			registering.halt(*self, process());
		});
	}

	void announce(CrustaceanOffice office) const {
		visit(office, [&](const auto&, const auto& registering, const Optional<UID>&) {
			const std::string label = registering.getRole().abbreviation;
			TraceEvent(("CCRegister" + registering.getRole().roleName).c_str(), self->id)
			    .detail(label + "ID", registering.getInterface().id());
		});
	}

	void dismissIncumbent(CrustaceanOffice office) const {
		visit(office, [&](const auto& current, const auto&, const Optional<UID>& recruit) {
			const Optional<Key> holder = current.getInterface().locality.processId();
			if (self->id_worker.count(holder)) {
				reportHalt("CCHaltPrevious", current, recruit);
				current.halt(*self, holder);
			}
		});
	}

	void seat(CrustaceanOffice office) const {
		visit(office, [&](const auto&, const auto& registering, const Optional<UID>&) {
			registering.setInterfaceToDbInfo(*self);
		});
	}

	void tell() const {
		if (!request.reply.isSet() && priority != request.priorityInfo) {
			request.reply.send(RegisterWorkerReply(processClass, priority));
		}
	}
};

extern "C" {
uint64_t crustacean_enrolment_hold(CrustaceanEnrolment*, CrustaceanCompletion);

void crustacean_enrolment_drop(CrustaceanEnrolment* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_enrolment_find_coordinators(CrustaceanEnrolment* desk) {
	desk->coordinators = desk->connection.tryResolveHostnames();
	return awaited(success(desk->coordinators));
}
CrustaceanAllegiance crustacean_enrolment_allegiance(CrustaceanEnrolment* desk) {
	const UID worker = desk->request.clusterId.orDefault(UID()), cluster = desk->self->clusterId->get().orDefault(UID());
	return { { worker.first(), worker.second() },
		     { cluster.first(), cluster.second() },
		     desk->request.clusterId.present(),
		     desk->self->clusterId->get().present(),
		     desk->request.processClass == ProcessClass::TesterClass };
}
void crustacean_enrolment_refuse(CrustaceanEnrolment* desk) {
	desk->refuse();
}
CrustaceanEnrolmentApplication crustacean_enrolment_application(CrustaceanEnrolment* desk) {
	return desk->application();
}
void crustacean_enrolment_note_peers(CrustaceanEnrolment* desk) {
	desk->notePeers();
}
void crustacean_enrolment_greet(CrustaceanEnrolment* desk, CrustaceanGreeting greeting) {
	desk->greet(greeting);
}
void crustacean_enrolment_await_recruits(CrustaceanEnrolment* desk) {
	desk->awaitRecruits();
}
void crustacean_enrolment_appraise(CrustaceanEnrolment* desk) {
	desk->appraise();
}
void crustacean_enrolment_note_exclusion(CrustaceanEnrolment* desk) {
	desk->noteExclusion();
}
void crustacean_enrolment_enter(CrustaceanEnrolment* desk) {
	desk->enter();
}
void crustacean_enrolment_renew(CrustaceanEnrolment* desk) {
	desk->renew();
}
void crustacean_enrolment_replace_interface(CrustaceanEnrolment* desk) {
	desk->replaceInterface();
}
void crustacean_enrolment_follow_knobs(CrustaceanEnrolment* desk) {
	desk->followKnobs();
}
int32_t crustacean_enrolment_wants_database_info(CrustaceanEnrolment* desk) {
	return desk->request.requestDbInfo;
}
void crustacean_enrolment_publish(CrustaceanEnrolment* desk) {
	desk->publish();
}
void crustacean_enrolment_review(CrustaceanEnrolment* desk) {
	checkOutstandingRequests(desk->self);
}
CrustaceanEnrolmentArrival crustacean_enrolment_arrival(CrustaceanEnrolment* desk, CrustaceanOffice office) {
	return desk->arrival(office);
}
void crustacean_enrolment_turn_away(CrustaceanEnrolment* desk, CrustaceanOffice office) {
	desk->turnAway(office);
}
void crustacean_enrolment_announce(CrustaceanEnrolment* desk, CrustaceanOffice office) {
	desk->announce(office);
}
void crustacean_enrolment_dismiss(CrustaceanEnrolment* desk, CrustaceanOffice office) {
	desk->dismissIncumbent(office);
}
void crustacean_enrolment_seat(CrustaceanEnrolment* desk, CrustaceanOffice office) {
	desk->seat(office);
}
void crustacean_enrolment_tell(CrustaceanEnrolment* desk) {
	desk->tell();
}
}

static Future<Void> registerWorker(const RegisterWorkerRequest& request,
                                   ClusterControllerData* self,
                                   const ClusterConnectionString& connection,
                                   ConfigBroadcaster* broadcaster) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_enrolment_hold(new CrustaceanEnrolment(request, self, connection, broadcaster), completion);
	});
}
