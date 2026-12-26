#include "CrustaceanStatusDocument.h"
#include "fdbserver/Knobs.h"
#include <regex>

extern "C" {
void crustacean_status_data(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_logs(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
void crustacean_status_tolerance(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_status_spare_log_zones(CrustaceanKey question);
void crustacean_status_limit(CrustaceanKey question, int32_t loud, CrustaceanCollector<CrustaceanKey>);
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

	template <class Ask>
	CrustaceanSection answer(Ask ask) {
		CrustaceanSection section;
		Value question = writer.toValue();
		ask(toCrustacean(question),
		    CrustaceanCollector<CrustaceanKey>{ &section, [](void* section, CrustaceanKey answer) {
			                                       *static_cast<CrustaceanSection*>(section) =
			                                           CrustaceanSection::read(toRef(answer));
		                                       } });
		return section;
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
	CrustaceanSection section;
	BinaryReader reader(answer, AssumeVersion(defaultProtocolVersion));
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
