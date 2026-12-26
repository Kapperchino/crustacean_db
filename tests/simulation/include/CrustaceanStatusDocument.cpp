#include <regex>
#include "CrustaceanStatusDocument.h"
#include "fdbserver/Knobs.h"

extern "C" {
void crustacean_status_data(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_logs(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_tolerance(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_status_spare_log_zones(CrustaceanKey question);
void crustacean_status_limit(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_recovery(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_bounce(int32_t stage, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_clients(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_client_issues(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_traffic(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_rates(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_reads(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_manifest(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_granule_workers(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_status_fully_replicated(CrustaceanKey question);
int64_t crustacean_status_exemption(CrustaceanKey question);
int32_t crustacean_status_separate_stream(CrustaceanKey question);
void crustacean_status_hit_rate(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_machines(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void* crustacean_survey_open(CrustaceanKey question);
void crustacean_survey_close(void* survey);
void crustacean_survey_note(void* survey, CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_survey_processes(const void* survey, CrustaceanCollector<CrustaceanKey>);
}

namespace {

#ifdef CRUSTACEAN_SHADOW
constexpr int32_t STATUS_LOUD = 0;
#else
constexpr int32_t STATUS_LOUD = 1;
#endif

class StatusQuestion {
public:
	template <class T>
	StatusQuestion& add(const T& field) {
		writer << field;
		return *this;
	}
	StatusQuestion& add(const std::string& text) { return add(StringRef(text)); }
	StatusQuestion& add(const TraceEventFields& fields) {
		add(int32_t(fields.size()));
		for (const auto& [name, value] : fields) {
			add(name).add(value);
		}
		return *this;
	}
	template <class T, class Write>
	StatusQuestion& each(const std::vector<T>& items, Write write) {
		add(int32_t(items.size()));
		for (const auto& item : items) {
			write(item);
		}
		return *this;
	}

	StatusQuestion& add(const std::vector<TraceEventFields>& events) {
		return each(events, [&](const TraceEventFields& event) { add(event); });
	}

	template <class Ask>
	Value reply(Ask ask) {
		Value reply;
		Value question = writer.toValue();
		ask(toCrustacean(question),
		    CrustaceanCollector<CrustaceanKey>{ &reply, [](void* reply, CrustaceanKey answer) {
			                                       *static_cast<Value*>(reply) = Value(toRef(answer));
		                                       } });
		return reply;
	}
	template <class Ask>
	CrustaceanSection answer(Ask ask) {
		return CrustaceanSection::read(reply(ask));
	}
	template <class Ask>
	CrustaceanParts parts(Ask ask) {
		Value answer = reply([&](auto asked, auto receiver) { ask(asked, STATUS_LOUD, receiver); });
		BinaryReader reader(answer, AssumeVersion(defaultProtocolVersion));
		CrustaceanParts parts;
		int32_t count;
		reader >> count;
		for (int i = 0; i < count; i++) {
			parts.parts.push_back(CrustaceanFragment<JsonBuilderObject>(CrustaceanSection::read(reader)));
		}
		reader >> parts.number >> parts.code >> parts.reason;
		return parts;
	}
	Value toValue() { return writer.toValue(); }

private:
	BinaryWriter writer{ AssumeVersion(defaultProtocolVersion) };
};

std::string identityOf(const NetworkAddress& address) {
	return format("%s/%d/%d", address.ip.toString().c_str(), address.port, address.flags);
}

int32_t roleOf(const TLogSet& set) {
	return !set.isLocal ? 2 : set.locality == tagLocalitySatellite ? 1 : 0;
}

std::string rankOf(const NetworkAddress& address) {
	std::string rank = format("%04x%d", address.flags, address.ip.isV6());
	if (address.ip.isV6()) {
		for (uint8_t byte : address.ip.toV6()) {
			rank += format("%02x", byte);
		}
	} else {
		rank += format("%08x", address.ip.toV4());
	}
	return rank + format("%04x", address.port);
}

void describeSamples(StatusQuestion& question, const OpenDatabaseRequest::Samples& samples) {
	question.add(int32_t(samples.count)).add(int32_t(samples.samples.size()));
	for (const auto& [address, logGroup] : samples.samples) {
		question.add(rankOf(address))
		    .add(logGroup)
		    .add(address.toString())
		    .add(formatIpPort(address.ip, address.port));
	}
}

void describeNamed(StatusQuestion& question, const std::map<Key, OpenDatabaseRequest::Samples>& named) {
	question.add(int32_t(named.size()));
	for (const auto& [name, samples] : named) {
		question.add(name);
		describeSamples(question, samples);
	}
}

void forgetSilentClients(CrustaceanClients* clients) {
	std::erase_if(*clients, [](const auto& client) {
		return now() - client.second.first >= 2 * SERVER_KNOBS->COORDINATOR_REGISTER_INTERVAL;
	});
}

void describeLocality(StatusQuestion& question, const LocalityData& locality) {
	std::vector<std::pair<StringRef, StringRef>> tags;
	for (const auto& [name, value] : locality._data) {
		if (value.present()) {
			tags.emplace_back(name, value.get());
		}
	}
	question.each(tags, [&](const auto& tag) { question.add(tag.first).add(tag.second); });
}

void describeSet(StatusQuestion& question, const TLogSet& set, const CrustaceanSeats& seats) {
	ASSERT_WE_THINK(!set.isLocal || set.tLogs.empty() || set.tLogReplicationFactor > 0);
	question
	    .each(set.tLogs,
	          [&](const OptionalInterface<TLogInterface>& log) {
		          question.add(log.id().first()).add(log.present());
		          if (log.present()) {
			          NetworkAddress address = log.interf().address();
			          question.add(address.toString()).add(seats.count(address) > 0);
		          }
	          })
	    .add(roleOf(set))
	    .add(set.tLogReplicationFactor)
	    .add(set.tLogWriteAntiQuorum);
}

} // namespace

CrustaceanSection CrustaceanSection::read(StringRef answer) {
	BinaryReader reader(answer, AssumeVersion(defaultProtocolVersion));
	return read(reader);
}

CrustaceanSection CrustaceanSection::read(BinaryReader& reader) {
	CrustaceanSection section;
	reader >> section.text >> section.elements >> section.measured >> section.number >> section.code;
	return section;
}

JsonBuilderObject crustaceanDataState(const std::vector<TraceEventFields>& events, int teamSize, int* copiesRemaining) {
	StatusQuestion question;
	question.add(events[0]).add(events[1]).add(events[2]).add(int32_t(2)).add(events[3]).add(events[4]);
	question.add(int32_t(teamSize));
	for (int urgency : { SERVER_KNOBS->PRIORITY_TEAM_0_LEFT,
	                     SERVER_KNOBS->PRIORITY_TEAM_1_LEFT,
	                     SERVER_KNOBS->PRIORITY_TEAM_2_LEFT,
	                     SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY,
	                     SERVER_KNOBS->PRIORITY_POPULATE_REGION,
	                     SERVER_KNOBS->PRIORITY_MERGE_SHARD,
	                     SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT,
	                     SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER,
	                     SERVER_KNOBS->PRIORITY_TEAM_HEALTHY,
	                     SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE,
	                     SERVER_KNOBS->PRIORITY_RECOVER_MOVE }) {
		question.add(int32_t(urgency));
	}
	CrustaceanSection section = question.add(int32_t(*copiesRemaining)).answer([](auto asked, auto receiver) {
		crustacean_status_data(asked, STATUS_LOUD, receiver);
	});
	*copiesRemaining = section.number;
	return CrustaceanFragment<JsonBuilderObject>(section);
}

JsonBuilderArray crustaceanLogDocument(const LogSystemConfig& logs, const CrustaceanSeats& seats, int* tolerance) {
	StatusQuestion question;
	auto describe = [&](const TLogSet& set) { describeSet(question, set, seats); };
	question.add(int32_t(1 + logs.oldTLogs.size()));
	question.add(uint64_t(logs.epoch)).add(true).add(logs.recoveredAt).each(logs.tLogs, describe);
	for (const auto& old : logs.oldTLogs) {
		question.add(uint64_t(old.epoch)).add(false).add(old.epochBegin).add(old.epochEnd).each(old.tLogs, describe);
	}
	CrustaceanSection section = question.add(int32_t(*tolerance)).answer(crustacean_status_logs);
	*tolerance = section.number;
	return CrustaceanFragment<JsonBuilderArray>(section);
}

JsonBuilderObject crustaceanFaultTolerance(const DatabaseConfiguration& configuration,
                                           CrustaceanCoordinatorView view,
                                           const std::vector<WorkerDetails>& workers,
                                           CrustaceanSurvivors survivors) {
	StatusQuestion question;
	CrustaceanSection section =
	    question.add(int32_t(configuration.maxZoneFailuresTolerated(survivors.fullyReplicatedRegions, false)))
	        .add(int32_t(configuration.maxZoneFailuresTolerated(survivors.fullyReplicatedRegions, true)))
	        .add(survivors.underMaintenance)
	        .add(int32_t(view.coordinators.clientLeaderServers.size()))
	        .each(view.reachable, [&](const NetworkAddress& address) { question.add(identityOf(address)); })
	        .each(workers,
	              [&](const WorkerDetails& worker) {
		              question.add(identityOf(worker.interf.address()))
		                  .add(worker.interf.locality.zoneId().orDefault(""_sr));
	              })
	        .add(int32_t(survivors.spareLogZones))
	        .add(int32_t(survivors.replicasRemaining))
	        .add(int32_t(survivors.logTolerance))
	        .answer(crustacean_status_tolerance);
	return CrustaceanFragment<JsonBuilderObject>(section);
}

int crustaceanSpareLogZones(const std::vector<WorkerDetails>& workers, const DatabaseConfiguration& configuration) {
	std::vector<LocalityData> eligible;
	for (const auto& worker : workers) {
		if (worker.processClass.machineClassFitness(ProcessClass::TLog) < ProcessClass::NeverAssign &&
		    !configuration.isExcludedServer(worker.interf.addresses(), worker.interf.locality)) {
			eligible.push_back(worker.interf.locality);
		}
	}
	StatusQuestion question;
	question.add(int32_t(configuration.storageTeamSize))
	    .add(int32_t(configuration.tLogReplicationFactor))
	    .add(int32_t(configuration.remoteTLogReplicationFactor))
	    .add(int32_t(configuration.usableRegions))
	    .each(configuration.regions,
	          [&](const RegionInfo& region) {
		          question.add(region.dcId)
		              .add(region.priority)
		              .add(region.satelliteTLogReplicationFactor)
		              .each(region.satellites,
		                    [&](const SatelliteInfo& satellite) { question.add(satellite.dcId); });
	          })
	    .each(eligible,
	          [&](const LocalityData& locality) { question.add(locality.zoneId().get()).add(locality.dcId()); });
	return crustacean_status_spare_log_zones(toCrustacean(question.toValue()));
}

JsonBuilderObject crustaceanPerfLimit(const TraceEventFields& ratekeeper, double released, double limit) {
	StatusQuestion question;
	return CrustaceanFragment<JsonBuilderObject>(
	    question.add(released).add(limit).add(ratekeeper).answer([](auto asked, auto receiver) {
		    crustacean_status_limit(asked, STATUS_LOUD, receiver);
	    }));
}

CrustaceanParts crustaceanRecovery(const TraceEventFields& state,
                                   const TraceEventFields& available,
                                   const TraceEventFields& generations,
                                   const ErrorOr<Version>& readVersion) {
	StatusQuestion question;
	question.add(state).add(available).add(generations).add(readVersion.present());
	if (readVersion.present()) {
		question.add(readVersion.get());
	}
	return question.add(int64_t(SERVER_KNOBS->VERSIONS_PER_SECOND)).parts(crustacean_status_recovery);
}

JsonBuilderObject crustaceanBounceImpact(int stage) {
	return CrustaceanFragment<JsonBuilderObject>(StatusQuestion().answer(
	    [&](auto, auto receiver) { crustacean_status_bounce(stage, receiver); }));
}

JsonBuilderObject crustaceanClients(CrustaceanClients* clients) {
	forgetSilentClients(clients);
	StatusQuestion question;
	question.add(int32_t(clients->size()));
	for (const auto& [address, client] : *clients) {
		const OpenDatabaseRequest& request = client.second;
		question.add(int32_t(request.clientCount)).add(int32_t(request.supportedVersions.size()));
		for (const auto& [version, samples] : request.supportedVersions) {
			question.add(version.protocolVersion).add(version.clientVersion).add(version.sourceVersion);
			describeSamples(question, samples);
		}
		describeNamed(question, request.maxProtocolSupported);
	}
	return CrustaceanFragment<JsonBuilderObject>(question.answer(crustacean_status_clients));
}

JsonBuilderArray crustaceanClientIssues(CrustaceanClients* clients) {
	forgetSilentClients(clients);
	StatusQuestion question;
	std::vector<std::pair<Key, OpenDatabaseRequest::Samples>> issues;
	for (const auto& [address, client] : *clients) {
		issues.insert(issues.end(), client.second.issues.begin(), client.second.issues.end());
	}
	question.each(issues, [&](const auto& issue) {
		question.add(issue.first);
		describeSamples(question, issue.second);
	});
	return CrustaceanFragment<JsonBuilderArray>(question.answer(crustacean_status_client_issues));
}

CrustaceanParts crustaceanTraffic(const std::vector<TraceEventFields>& grvProxies,
                                  const std::vector<TraceEventFields>& commitProxies) {
	return StatusQuestion().add(grvProxies).add(commitProxies).parts(crustacean_status_traffic);
}

CrustaceanParts crustaceanRates(const TraceEventFields& ratekeeper, const TraceEventFields& batchRatekeeper) {
	return StatusQuestion()
	    .add(ratekeeper)
	    .add(batchRatekeeper)
	    .add(int64_t(SERVER_KNOBS->VERSIONS_PER_SECOND))
	    .parts(crustacean_status_rates);
}

CrustaceanParts crustaceanReads(const std::vector<TraceEventFields>& storage) {
	return StatusQuestion().add(storage).parts(crustacean_status_reads);
}

CrustaceanParts crustaceanManifest(const TraceEventFields& manager) {
	return StatusQuestion().add(manager).parts(crustacean_status_manifest);
}

CrustaceanParts crustaceanGranuleWorkers(const std::vector<TraceEventFields>& workers) {
	return StatusQuestion().add(workers).parts(crustacean_status_granule_workers);
}

int crustaceanFullyReplicated(const std::vector<Optional<int>>& regions, int team, int usableRegions) {
	StatusQuestion question;
	question.add(int32_t(team)).add(int32_t(usableRegions));
	question.each(regions, [&](const Optional<int>& copies) {
		question.add(copies.present());
		if (copies.present()) {
			question.add(int32_t(copies.get()));
		}
	});
	Value asked = question.toValue();
	return crustacean_status_fully_replicated(toCrustacean(asked));
}

int64_t crustaceanExemption(Version until, Version readVersion) {
	Value asked = StatusQuestion()
	                  .add(int64_t(readVersion))
	                  .add(int64_t(CLIENT_KNOBS->CORE_VERSIONSPERSECOND))
	                  .add(int64_t(until))
	                  .toValue();
	return crustacean_status_exemption(toCrustacean(asked));
}

int crustaceanSeparateStream(const std::vector<CrustaceanLogStream>& logged,
                             const std::vector<CrustaceanLogStream>& shared) {
	StatusQuestion question;
	auto describe = [&](const CrustaceanLogStream& stream) {
		question.add(stream.range.begin).add(stream.range.end);
		question.add(stream.destination.first()).add(stream.destination.second());
	};
	Value asked = question.each(logged, describe).each(shared, describe).toValue();
	return crustacean_status_separate_stream(toCrustacean(asked));
}

CrustaceanParts crustaceanHitRate(const std::string& name, const std::vector<TraceEventFields>& processes) {
	return StatusQuestion().add(name).add(processes).parts(crustacean_status_hit_rate);
}

JsonBuilderObject crustaceanMachines(const std::map<NetworkAddress, TraceEventFields>& events,
                                     const std::vector<WorkerDetails>& workers,
                                     const Optional<DatabaseConfiguration>& configuration,
                                     int* failures) {
	std::map<NetworkAddress, LocalityData> localities;
	std::map<NetworkAddress, std::string> datacenters;
	for (const auto& worker : workers) {
		const LocalityData& locality = worker.interf.locality;
		localities[worker.interf.address()] = locality;
		if (locality.dcId().present()) {
			datacenters[worker.interf.address()] = locality.dcId().get().printable();
		}
	}
	StatusQuestion question;
#ifdef __linux__
	question.add(true);
#else
	question.add(false);
#endif
	question.add(int32_t(events.size()));
	for (const auto& [address, event] : events) {
		auto datacenter = datacenters.find(address);
		auto locality = localities.find(address);
		question.add(address.ip.toString()).add(datacenter != datacenters.end());
		if (datacenter != datacenters.end()) {
			question.add(datacenter->second);
		}
		question.add(locality != localities.end());
		if (locality != localities.end()) {
			describeLocality(question, locality->second);
		}
		question.add(configuration.present());
		if (configuration.present()) {
			NetworkAddressList addresses;
			addresses.address = address;
			question.add(configuration.get().isExcludedServer(
			    addresses, locality != localities.end() ? locality->second : LocalityData()));
		}
		question.add(event);
	}
	CrustaceanSection section = question.answer(
	    [](auto asked, auto receiver) { crustacean_status_machines(asked, STATUS_LOUD, receiver); });
	*failures = section.number;
	return CrustaceanFragment<JsonBuilderObject>(section);
}

namespace {

enum class Finding : int32_t { OpenError, Memory, Holder, Coordinator, CommitProxy, GrvProxy, Log, Storage, Process };

StatusQuestion aboutFinding(Finding finding) {
	StatusQuestion question;
	question.add(int32_t(finding));
	return question;
}

StatusQuestion aboutHolder(Finding finding, const CrustaceanRoleHolder& holder) {
	StatusQuestion question = aboutFinding(finding);
	question.add(identityOf(holder.address)).add(holder.id.shortString()).add(holder.role);
	return question;
}

std::string tell(void* survey, StatusQuestion& question) {
	CrustaceanParts answer = question.parts([&](auto asked, int32_t loud, auto receiver) {
		crustacean_survey_note(survey, asked, loud, receiver);
	});
	crustaceanThrow(answer.code);
	return answer.reason.toString();
}

void tell(void* survey, StatusQuestion& question, CrustaceanStatusSurvey::Reasons* reasons) {
	std::string reason = tell(survey, question);
	if (!reason.empty()) {
		reasons->insert(reason);
	}
}

std::string momentOf(const TraceEventFields& event) {
	std::string time;
	event.tryGetValue("Time", time);
	time_t moment = (time_t)atof(time.c_str());
	char buffer[128];
	strftime(buffer, 128, "%c", localtime(&moment));
	return buffer;
}

} // namespace

void CrustaceanStatusSurvey::Close::operator()(void* survey) const {
	crustacean_survey_close(survey);
}

CrustaceanStatusSurvey::CrustaceanStatusSurvey(const std::vector<ProcessIssues>& issues) {
	StatusQuestion question;
	question.each(issues, [&](const ProcessIssues& process) {
		question.add(process.address.toString()).add(int32_t(process.issues.size()));
		for (const auto& issue : process.issues) {
			question.add(issue);
		}
	});
	survey.reset(crustacean_survey_open(toCrustacean(question.toValue())));
}

void CrustaceanStatusSurvey::noteOpenError(NetworkAddress address, const TraceEventFields& event, Reasons* reasons) {
	tell(survey.get(), aboutFinding(Finding::OpenError).add(address.toString()).add(event), reasons);
}

void CrustaceanStatusSurvey::noteMemory(const Optional<Key>& machine,
                                  const TraceEventFields& metrics,
                                  const TraceEventFields& start) {
	tell(survey.get(), aboutFinding(Finding::Memory).add(machine).add(metrics).add(start));
}

void CrustaceanStatusSurvey::addHolder(const CrustaceanRoleHolder& holder) {
	StatusQuestion question = aboutHolder(Finding::Holder, holder);
	tell(survey.get(), question);
}

void CrustaceanStatusSurvey::addCoordinatorRole(NetworkAddress address) {
	tell(survey.get(), aboutFinding(Finding::Coordinator).add(identityOf(address)));
}

void CrustaceanStatusSurvey::addCommitProxy(const CrustaceanRoleHolder& holder, const Events& events) {
	tell(survey.get(),
	     aboutHolder(Finding::CommitProxy, holder)
	         .add(events.at("CommitLatencyMetrics"))
	         .add(events.at("CommitLatencyBands"))
	         .add(events.at("CommitBatchingWindowSize")));
}

void CrustaceanStatusSurvey::addGrvProxy(const CrustaceanRoleHolder& holder, const Events& events) {
	tell(survey.get(),
	     aboutHolder(Finding::GrvProxy, holder)
	         .add(events.at("GRVLatencyMetrics"))
	         .add(events.at("GRVBatchLatencyMetrics"))
	         .add(events.at("GRVLatencyBands")));
}

void CrustaceanStatusSurvey::addLog(const CrustaceanRoleHolder& holder, const Events& events) {
	tell(survey.get(), aboutHolder(Finding::Log, holder).add(events.at("TLogMetrics")));
}

void CrustaceanStatusSurvey::addStorage(const CrustaceanRoleHolder& holder,
                                  const StorageServerMetaInfo& server,
                                  const Events& events) {
	StatusQuestion question = aboutHolder(Finding::Storage, holder);
	question.add(server.isTss()).add(server.metadata.present());
	if (server.metadata.present()) {
		question.add(json_spirit::write_string(json_spirit::mValue(server.metadata.get().toJSON())));
	}
	for (const char* name : { "StorageMetrics",
	                          "ReadLatencyMetrics",
	                          "ReadLatencyBands",
	                          "BusiestReadTag",
	                          "BusiestWriteTag",
	                          "RocksDBMetrics" }) {
		question.add(events.at(name));
	}
	question.add(Version(0))
	    .add(double(SERVER_KNOBS->STORAGE_LOGGING_DELAY * SERVER_KNOBS->VERSIONS_PER_SECOND))
	    .add(int64_t(SERVER_KNOBS->VERSIONS_PER_SECOND))
	    .add(int64_t(SERVER_KNOBS->ROCKSDB_BLOCK_CACHE_SIZE));
	tell(survey.get(), question);
}

void CrustaceanStatusSurvey::addProcess(const ProcessView& view, Reasons* reasons) {
	const WorkerInterface& worker = view.worker.interf;
	StatusQuestion question = aboutFinding(Finding::Process);
	question.add(identityOf(worker.address()))
	    .add(printable(worker.locality.processId()))
	    .add(worker.locality.machineId())
	    .add(worker.address().toString())
	    .add(view.healthyZone.present() && view.healthyZone == worker.locality.zoneId());
	describeLocality(question, worker.locality);
	question.add(view.metrics).add(view.start).add(view.machine).add(view.network).add(view.error.size() > 0);
	if (view.error.size() > 0) {
		question.add(view.error).add(momentOf(view.error));
	}
	question.add(view.configuration.present());
	if (view.configuration.present()) {
		question.add(view.configuration.get().isExcludedServer(worker.addresses(), worker.locality));
	}
	question.add(view.worker.processClass.toString())
	    .add(view.worker.processClass.sourceString())
	    .add(view.worker.degraded);
	tell(survey.get(), question, reasons);
}

JsonBuilderObject CrustaceanStatusSurvey::processes() const {
	return CrustaceanFragment<JsonBuilderObject>(StatusQuestion().answer(
	    [&](auto, auto receiver) { crustacean_survey_processes(survey.get(), receiver); }));
}

static CrustaceanStatement withoutPaddedMantissas(CrustaceanStatement statement) {
	static const std::regex padded("(\\.[0-9]*[1-9])0+(e[+-])|\\.0+(e[+-])");
	statement.text = std::regex_replace(statement.text, padded, "$1$2$3");
	return statement;
}

void crustaceanCompare(const CrustaceanStatement& written, const CrustaceanStatement& ported) {
	const CrustaceanStatement upstream = withoutPaddedMantissas(written);
	if (upstream != ported) {
		TraceEvent(SevError, "CrustaceanStatusDiffers")
		    .setMaxFieldLength(-1)
		    .setMaxEventLength(-1)
		    .detail("Upstream", upstream.text)
		    .detail("Ported", ported.text)
		    .detail("UpstreamCode", upstream.code)
		    .detail("PortedCode", ported.code)
		    .detail("UpstreamLength", upstream.length)
		    .detail("PortedLength", ported.length)
		    .detail("UpstreamElements", upstream.elements)
		    .detail("PortedElements", ported.elements)
		    .detail("UpstreamNumber", upstream.number)
		    .detail("PortedNumber", ported.number);
	}
	ASSERT(upstream == ported);
}
