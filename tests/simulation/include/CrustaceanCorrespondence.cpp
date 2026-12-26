#include "CrustaceanCorrespondence.h"
#include "CrustaceanItems.h"
#include "CrustaceanStatusDocument.h"
#include "fdbclient/BackupContainer.h"
#include "fdbserver/BlobGranuleServerCommon.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "fdbserver/DataDistribution.actor.h"
#include "fdbserver/Knobs.h"

namespace {

struct CrustaceanCorrespondence {
	CrustaceanNotebook notebook;
	int* figure = nullptr;
	CrustaceanOverlays overlays;
};

struct CrustaceanSubjectView {
	const WorkerInterface* worker;
	CrustaceanKey id;
};

struct CrustaceanWorkloadStaff {
	CrustaceanReignItems<const WorkerInterface*> commitProxies, grvProxies;
	const WorkerInterface* ratekeeper;
	int64_t versionsPerSecond;
};

struct CrustaceanFound {
	int32_t present;
	CrustaceanKey value;

	Optional<StorageWiggleMetrics> read() const {
		return present ? Optional<StorageWiggleMetrics>(ObjectReader::fromStringRef<StorageWiggleMetrics>(
		                     toRef(value), IncludeVersion()))
		               : Optional<StorageWiggleMetrics>();
	}
};

struct CrustaceanMotion {
	int32_t state;
	double since;

	StatusObject describe(const StorageWiggleMetrics& metrics) const {
		auto described = metrics.toJSON();
		described["state"] = StorageWiggler::getWiggleStateStr(static_cast<StorageWiggler::State>(state));
		described["last_state_change_timestamp"] = since;
		described["last_state_change_datetime"] = epochsToGMTString(since);
		return described;
	}
};

struct CrustaceanMotions {
	CrustaceanMotion primary, remote;
};

BinaryWriter asking() {
	return BinaryWriter(AssumeVersion(defaultProtocolVersion));
}

BinaryReader reading(const Value& answer) {
	return BinaryReader(answer, AssumeVersion(defaultProtocolVersion));
}

void write(BinaryWriter& writer, const TraceEventFields& event) {
	writer << int32_t(event.size());
	for (const auto& [name, value] : event) {
		writer << StringRef(name) << StringRef(value);
	}
}

TraceEventFields readEvent(BinaryReader& reader) {
	int32_t count;
	reader >> count;
	TraceEventFields event;
	for (int field = 0; field < count; field++) {
		StringRef name, value;
		reader >> name >> value;
		event.addField(name.toString(), value.toString());
	}
	return event;
}

Value eventWire(const TraceEventFields& event) {
	BinaryWriter writer = asking();
	write(writer, event);
	return writer.toValue();
}

std::vector<Optional<TraceEventFields>> readEvents(const Value& answer) {
	BinaryReader reader = reading(answer);
	int32_t count;
	reader >> count;
	std::vector<Optional<TraceEventFields>> events(count);
	for (auto& event : events) {
		bool present;
		reader >> present;
		if (present) {
			event = readEvent(reader);
		}
	}
	return events;
}

std::vector<CrustaceanEventMap> readDossiers(const Value& answer) {
	BinaryReader reader = reading(answer);
	int32_t count;
	reader >> count;
	std::vector<CrustaceanEventMap> dossiers(count);
	for (auto& dossier : dossiers) {
		int32_t chapters;
		reader >> chapters;
		for (int chapter = 0; chapter < chapters; chapter++) {
			StringRef name;
			reader >> name;
			dossier[name.toString()] = readEvent(reader);
		}
	}
	return dossiers;
}

std::vector<const WorkerInterface*> pointersTo(const std::vector<Optional<WorkerDetails>>& workers) {
	std::vector<const WorkerInterface*> pointers;
	for (const auto& worker : workers) {
		pointers.push_back(worker.present() ? &worker.get().interf : nullptr);
	}
	return pointers;
}

CrustaceanInquiry* toInquiry(CrustaceanInquiry inquiry) {
	return new CrustaceanInquiry(std::move(inquiry));
}

template <class Result, class Start, class... Arguments>
Future<Result> correspond(Start start, Arguments... arguments) {
	return CrustaceanActor<Result, CrustaceanInspected<Result>>::run(
	    [&](CrustaceanCompletion completion) { return start(arguments..., completion); });
}

Value healthWire(const KMSHealthStatus& health) {
	BinaryWriter writer = asking();
	writer << health.canConnectToKms << health.canConnectToEKP << health.lastUpdatedTS;
	return writer.toValue();
}

KMSHealthStatus readHealth(const Value& answer) {
	KMSHealthStatus health;
	BinaryReader reader = reading(answer);
	reader >> health.canConnectToKms >> health.canConnectToEKP >> health.lastUpdatedTS;
	return health;
}

Value motionsWire(const GetStorageWigglerStateReply& reply) {
	BinaryWriter writer = asking();
	writer << int32_t(reply.primary) << reply.lastStateChangePrimary << int32_t(reply.remote)
	       << reply.lastStateChangeRemote;
	return writer.toValue();
}

Value restorationWire(const Optional<BlobRestoreState>& found) {
	BinaryWriter writer = asking();
	writer << found.present();
	if (found.present()) {
		const BlobRestoreState& state = found.get();
		writer << int32_t(state.phase) << int32_t(state.progress) << int64_t(state.phaseStartTs[state.phase])
		       << int64_t(state.phaseStartTs[STARTING_MIGRATOR])
		       << (state.error.present() ? state.error.get() : ""_sr);
	}
	return writer.toValue();
}

Value spanWire(const BackupDescription& description) {
	BinaryWriter writer = asking();
	for (const auto& version : { description.minLogBegin, description.contiguousLogEnd }) {
		writer << version.present();
		if (version.present()) {
			writer << version.get();
		}
	}
	return writer.toValue();
}

} // namespace

extern "C" {
uint64_t crustacean_inspect_events(CrustaceanCorrespondence,
                                   CrustaceanReignItems<const WorkerInterface*>,
                                   CrustaceanKey event,
                                   CrustaceanCompletion);
uint64_t crustacean_inspect_dossiers(CrustaceanCorrespondence,
                                     CrustaceanReignItems<CrustaceanSubjectView>,
                                     CrustaceanDossier,
                                     CrustaceanCompletion);
uint64_t crustacean_inspect_recovery(DatabaseContext*,
                                     CrustaceanCorrespondence,
                                     const WorkerInterface*,
                                     CrustaceanKey milestones,
                                     CrustaceanCompletion);
uint64_t crustacean_inspect_protocols(CrustaceanCorrespondence, const WorkerInterface*, CrustaceanCompletion);
uint64_t crustacean_inspect_data(CrustaceanCorrespondence,
                                 const WorkerInterface*,
                                 CrustaceanKey expectation,
                                 CrustaceanCompletion);
uint64_t crustacean_inspect_workload(CrustaceanCorrespondence,
                                     CrustaceanWorkloadStaff,
                                     CrustaceanInquiry*,
                                     CrustaceanCompletion);
uint64_t crustacean_inspect_page_cache(CrustaceanNotebook,
                                       CrustaceanInquiry* storage,
                                       CrustaceanInquiry* logs,
                                       CrustaceanCompletion);
uint64_t crustacean_inspect_granules(CrustaceanCorrespondence,
                                     const WorkerInterface* manager,
                                     CrustaceanReignItems<const WorkerInterface*>,
                                     CrustaceanCompletion);
uint64_t crustacean_inspect_restoration(CrustaceanNotebook, CrustaceanInquiry*, CrustaceanCompletion);
uint64_t crustacean_inspect_keeper(CrustaceanInquiry*, double patience, CrustaceanCompletion);
uint64_t crustacean_inspect_rounds(DatabaseContext*,
                                   CrustaceanNotebook,
                                   CrustaceanKey primary,
                                   CrustaceanKey remote,
                                   int32_t first,
                                   int32_t regions,
                                   CrustaceanInquiry*,
                                   CrustaceanCompletion);

WorkerInterface* crustacean_inspection_worker_copy(const WorkerInterface* worker) {
	return new WorkerInterface(*worker);
}
void crustacean_inspection_worker_drop(WorkerInterface* worker) {
	delete worker;
}
CrustaceanOperation* crustacean_inspection_ask(const WorkerInterface* worker, CrustaceanKey event) {
	EventLogRequest request =
	    event.count > 0 ? EventLogRequest(Standalone<StringRef>(toRef(event))) : EventLogRequest();
	return toOperation(map(worker->eventLogRequest.getReply(request), &eventWire));
}
void crustacean_inspection_overlay(JsonBuilderObject* section, CrustaceanKey addition) {
	section->addContents(CrustaceanFragment<JsonBuilderObject>(CrustaceanSection::read(toRef(addition))));
}
CrustaceanOperation* crustacean_inspection_mutation_log() {
	return toOperation(map(getMutationLogUrl(), [](const std::string& url) { return Value(StringRef(url)); }));
}
CrustaceanOperation* crustacean_inspection_log_span(CrustaceanKey url) {
	return toOperation(guarded([&]() -> Future<Value> {
		Reference<IBackupContainer> container = IBackupContainer::openContainer(toRef(url).toString(), {}, {});
		return map(container->describeBackup(),
		           [container](const BackupDescription& description) { return spanWire(description); });
	}));
}
CrustaceanOperation* crustacean_inquiry_start(const CrustaceanInquiry* inquiry) {
	return toOperation(guarded(*inquiry));
}
void crustacean_inquiry_drop(CrustaceanInquiry* inquiry) {
	delete inquiry;
}
JsonBuilderObject* crustacean_inspection_rounds(CrustaceanFound primary,
                                                CrustaceanFound remote,
                                                CrustaceanMotions motions) {
	auto rounds = new JsonBuilderObject();
	auto describe = [&](const char* name, const CrustaceanFound& found, const CrustaceanMotion& motion) {
		Optional<StorageWiggleMetrics> metrics = found.read();
		if (metrics.present()) {
			(*rounds)[name] = motion.describe(metrics.get());
		}
	};
	describe("primary", primary, motions.primary);
	describe("remote", remote, motions.remote);
	return rounds;
}
}

Value crustaceanEventsWire(const CrustaceanEvents& events) {
	BinaryWriter writer = asking();
	writer << int32_t(events.size());
	for (const auto& event : events) {
		write(writer, event);
	}
	return writer.toValue();
}

Future<Optional<std::pair<WorkerEvents, std::set<std::string>>>> crustaceanLatestEvents(
    const std::vector<WorkerDetails>& workers,
    const std::string& event) {
	std::vector<const WorkerInterface*> asked;
	std::vector<NetworkAddress> addresses;
	for (const auto& worker : workers) {
		asked.push_back(&worker.interf);
		addresses.push_back(worker.interf.address());
	}
	Future<Value> answer = correspond<Value>(crustacean_inspect_events,
	                                         CrustaceanCorrespondence(),
	                                         CrustaceanReignItems(asked),
	                                         toCrustacean(StringRef(event)));
	return map(answer, [addresses](const Value& answer) {
		std::pair<WorkerEvents, std::set<std::string>> found;
		std::vector<Optional<TraceEventFields>> events = readEvents(answer);
		for (int i = 0; i < events.size(); i++) {
			if (!events[i].present()) {
				found.second.insert(addresses[i].toString());
			}
			found.first[addresses[i]] = events[i].orDefault(TraceEventFields());
		}
		return Optional<std::pair<WorkerEvents, std::set<std::string>>>(found);
	});
}

Future<std::vector<CrustaceanEventMap>> crustaceanDossiers(const std::vector<CrustaceanSubject>& subjects,
                                                           CrustaceanDossier dossier) {
	std::vector<CrustaceanSubjectView> views;
	for (const auto& subject : subjects) {
		views.push_back({ subject.worker, toCrustacean(StringRef(subject.id)) });
	}
	return map(correspond<Value>(crustacean_inspect_dossiers,
	                             CrustaceanCorrespondence(),
	                             CrustaceanReignItems(views),
	                             dossier),
	           &readDossiers);
}

Future<JsonBuilderObject> crustaceanRecoveryStatus(const Database& database,
                                                   const WorkerInterface& controller,
                                                   CrustaceanNotebook notebook,
                                                   int* stage) {
	BinaryWriter milestones = asking();
	for (auto event : { ClusterRecoveryEventType::CLUSTER_RECOVERY_GENERATION_EVENT_NAME,
	                    ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME,
	                    ClusterRecoveryEventType::CLUSTER_RECOVERY_AVAILABLE_EVENT_NAME }) {
		milestones << StringRef(getRecoveryEventName(event));
	}
	milestones << int64_t(SERVER_KNOBS->VERSIONS_PER_SECOND);
	Value question = milestones.toValue();
	return correspond<JsonBuilderObject>(crustacean_inspect_recovery,
	                                     toCrustacean(database),
	                                     CrustaceanCorrespondence{ notebook, stage, {} },
	                                     &controller,
	                                     toCrustacean(question));
}

Future<Optional<std::pair<int64_t, int64_t>>> crustaceanProtocols(const WorkerInterface& controller) {
	return map(correspond<Value>(crustacean_inspect_protocols, CrustaceanCorrespondence(), &controller),
	           [](const Value& answer) {
		           BinaryReader reader = reading(answer);
		           bool present;
		           reader >> present;
		           Optional<std::pair<int64_t, int64_t>> protocols;
		           if (present) {
			           int64_t newest, lowestCompatible;
			           reader >> newest >> lowestCompatible;
			           protocols = std::make_pair(newest, lowestCompatible);
		           }
		           return protocols;
	           });
}

Future<JsonBuilderObject> crustaceanDataMovement(const WorkerInterface& distributor,
                                                 int teamSize,
                                                 int* copiesRemaining) {
	BinaryWriter expectation = asking();
	expectation << int32_t(teamSize);
	for (int32_t urgency : crustaceanUrgencies()) {
		expectation << urgency;
	}
	expectation << int32_t(*copiesRemaining);
	Value question = expectation.toValue();
	return correspond<JsonBuilderObject>(crustacean_inspect_data,
	                                     CrustaceanCorrespondence{ {}, copiesRemaining, {} },
	                                     &distributor,
	                                     toCrustacean(question));
}

Future<JsonBuilderObject> crustaceanWorkload(const CrustaceanProxyWorkers& proxies,
                                             const WorkerInterface& ratekeeper,
                                             CrustaceanNotebook notebook,
                                             CrustaceanOverlays overlays,
                                             CrustaceanInquiry storage) {
	std::vector<const WorkerInterface*> commitProxies = pointersTo(proxies.commit), grvProxies = pointersTo(proxies.grv);
	CrustaceanWorkloadStaff staff{ commitProxies, grvProxies, &ratekeeper, SERVER_KNOBS->VERSIONS_PER_SECOND };
	return correspond<JsonBuilderObject>(
	    crustacean_inspect_workload, CrustaceanCorrespondence{ notebook, nullptr, overlays }, staff, toInquiry(storage));
}

Future<JsonBuilderObject> crustaceanPageCache(CrustaceanNotebook notebook,
                                              CrustaceanInquiry storage,
                                              CrustaceanInquiry logs) {
	return correspond<JsonBuilderObject>(
	    crustacean_inspect_page_cache, notebook, toInquiry(storage), toInquiry(logs));
}

Future<JsonBuilderObject> crustaceanGranules(const Optional<BlobManagerInterface>& manager,
                                             const std::vector<BlobWorkerInterface>& workers,
                                             CrustaceanWorkerSeats seats,
                                             CrustaceanNotebook notebook) {
	std::vector<const WorkerInterface*> asked;
	for (const auto& worker : workers) {
		asked.push_back(&seats[worker.address()]);
	}
	return correspond<JsonBuilderObject>(crustacean_inspect_granules,
	                                     CrustaceanCorrespondence{ notebook, nullptr, {} },
	                                     manager.present() ? &seats[manager.get().address()] : nullptr,
	                                     CrustaceanReignItems(asked));
}

Future<JsonBuilderObject> crustaceanRestoration(const Database& database, CrustaceanNotebook notebook) {
	return correspond<JsonBuilderObject>(crustacean_inspect_restoration, notebook, toInquiry([database]() {
		return map(BlobRestoreController::getState(makeReference<BlobRestoreController>(database, normalKeys)),
		           &restorationWire);
	}));
}

Future<KMSHealthStatus> crustaceanKeeperHealth(const Optional<EncryptKeyProxyInterface>& keeper) {
	CrustaceanInquiry* examination = keeper.present() ? toInquiry([keeper]() {
		return map(keeper.get().getHealthStatus.getReply(EncryptKeyProxyHealthStatusRequest()), &healthWire);
	})
	                                                  : nullptr;
	return map(correspond<Value>(crustacean_inspect_keeper, examination, FLOW_KNOBS->EKP_HEALTH_CHECK_REQUEST_TIMEOUT),
	           &readHealth);
}

Future<JsonBuilderObject> crustaceanWiggleRounds(const Optional<DataDistributorInterface>& distributor,
                                                 const DatabaseConfiguration& configuration,
                                                 const Database& database,
                                                 bool first,
                                                 CrustaceanNotebook notebook) {
	const Key primary = perpetualStorageWiggleStatsPrefix.withSuffix("primary"_sr);
	const Key remote = perpetualStorageWiggleStatsPrefix.withSuffix("remote"_sr);
	CrustaceanInquiry* motions = distributor.present() ? toInquiry([distributor]() {
		return map(distributor.get().storageWigglerState.getReply(GetStorageWigglerStateRequest()), &motionsWire);
	})
	                                                   : nullptr;
	return correspond<JsonBuilderObject>(crustacean_inspect_rounds,
	                                     toCrustacean(database),
	                                     notebook,
	                                     toCrustacean(primary),
	                                     toCrustacean(remote),
	                                     int32_t(first),
	                                     int32_t(configuration.regions.size() > 1),
	                                     motions);
}
