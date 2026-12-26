#pragma once
#include <unordered_map>
#include "CrustaceanMetadata.h"
#include "fdbclient/ClusterInterface.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/LogSystemConfig.h"
#include "fdbserver/Status.actor.h"
#include "fdbserver/WorkerInterface.actor.h"

struct CrustaceanSection {
	Standalone<StringRef> text;
	int32_t elements, measured, number, code;

	static CrustaceanSection read(StringRef answer);
	static CrustaceanSection read(BinaryReader&);
};

template <class Builder>
class CrustaceanFragment : public Builder {
public:
	explicit CrustaceanFragment(const CrustaceanSection& section) {
		crustaceanThrow(section.code);
		this->jsonText.back() = JsonBuilder::VString();
		this->jsonText.back().append(this->arena, (const char*)section.text.begin(), section.text.size());
		this->elements = section.elements;
		this->bytes = section.measured;
	}
};

struct CrustaceanCoordinatorView {
	const ServerCoordinators& coordinators;
	const std::vector<NetworkAddress>& reachable;
};

struct CrustaceanSurvivors {
	int spareLogZones, replicasRemaining, logTolerance, fullyReplicatedRegions;
	bool underMaintenance;
};

using CrustaceanSeats = std::unordered_map<NetworkAddress, WorkerInterface>;

JsonBuilderObject crustaceanDataState(const std::vector<TraceEventFields>& events, int teamSize, int* copiesRemaining);
JsonBuilderArray crustaceanLogDocument(const LogSystemConfig&, const CrustaceanSeats&, int* tolerance);
JsonBuilderObject crustaceanFaultTolerance(const DatabaseConfiguration&,
                                           CrustaceanCoordinatorView,
                                           const std::vector<WorkerDetails>&,
                                           CrustaceanSurvivors);
int crustaceanSpareLogZones(const std::vector<WorkerDetails>&, const DatabaseConfiguration&);
JsonBuilderObject crustaceanPerfLimit(const TraceEventFields& ratekeeper, double released, double limit);

struct CrustaceanParts {
	std::vector<JsonBuilderObject> parts;
	int number = 0, code = error_code_success;
	Value reason;
};

using CrustaceanClients = std::map<NetworkAddress, std::pair<double, OpenDatabaseRequest>>;

CrustaceanParts crustaceanRecovery(const TraceEventFields& state,
                                   const TraceEventFields& available,
                                   const TraceEventFields& generations,
                                   const ErrorOr<Version>& readVersion);
JsonBuilderObject crustaceanBounceImpact(int stage);
JsonBuilderObject crustaceanClients(CrustaceanClients*);
JsonBuilderArray crustaceanClientIssues(CrustaceanClients*);
CrustaceanParts crustaceanTraffic(const std::vector<TraceEventFields>& grvProxies,
                                  const std::vector<TraceEventFields>& commitProxies);
CrustaceanParts crustaceanRates(const TraceEventFields& ratekeeper, const TraceEventFields& batchRatekeeper);
CrustaceanParts crustaceanReads(const std::vector<TraceEventFields>& storage);
CrustaceanParts crustaceanHitRate(const std::string& name, const std::vector<TraceEventFields>& processes);
CrustaceanParts crustaceanManifest(const TraceEventFields& manager);
CrustaceanParts crustaceanGranuleWorkers(const std::vector<TraceEventFields>& workers);

struct CrustaceanLogStream {
	KeyRange range;
	UID destination;
};

int crustaceanFullyReplicated(const std::vector<Optional<int>>& regions, int team, int usableRegions);
int64_t crustaceanExemption(Version until, Version readVersion);
int crustaceanSeparateStream(const std::vector<CrustaceanLogStream>& logged,
                             const std::vector<CrustaceanLogStream>& shared);
JsonBuilderObject crustaceanMachines(const std::map<NetworkAddress, TraceEventFields>& events,
                                     const std::vector<WorkerDetails>&,
                                     const Optional<DatabaseConfiguration>&,
                                     int* failures);

struct ProcessView {
	const WorkerDetails& worker;
	const Optional<DatabaseConfiguration>& configuration;
	const Optional<Key>& healthyZone;
	const TraceEventFields &metrics, &start, &machine, &network, &error;
};

struct CrustaceanRoleHolder {
	NetworkAddress address;
	std::string role;
	UID id;
};

class CrustaceanStatusSurvey {
public:
	using Events = std::map<std::string, TraceEventFields>;
	using Reasons = std::set<std::string>;

	explicit CrustaceanStatusSurvey(const std::vector<ProcessIssues>&);

	void noteOpenError(NetworkAddress, const TraceEventFields&, Reasons*);
	void noteMemory(const Optional<Key>& machine, const TraceEventFields& metrics, const TraceEventFields& start);
	void addHolder(const CrustaceanRoleHolder&);
	void addCoordinatorRole(NetworkAddress);
	void addCommitProxy(const CrustaceanRoleHolder&, const Events&);
	void addGrvProxy(const CrustaceanRoleHolder&, const Events&);
	void addLog(const CrustaceanRoleHolder&, const Events&);
	void addStorage(const CrustaceanRoleHolder&, const StorageServerMetaInfo&, const Events&);
	void addProcess(const ProcessView&, Reasons*);
	JsonBuilderObject processes() const;

private:
	struct Close {
		void operator()(void* survey) const;
	};
	std::unique_ptr<void, Close> survey;
};

struct CrustaceanStatement {
	std::string text;
	int length = 0, elements = 0, number = 0, code = error_code_success;

	template <class Speak>
	static CrustaceanStatement of(int number, Speak speak) {
		CrustaceanStatement statement;
		try {
			statement.describe(speak(&number));
		} catch (Error& error) {
			statement.code = error.code();
		}
		statement.number = number;
		return statement;
	}

	void describe(const JsonBuilder& document) {
		text = document.getJson();
		length = document.getFinalLength();
		elements = document.size();
	}
	void describe(int64_t answer) { text = std::to_string(answer); }
	void describe(const CrustaceanParts& answer) {
		for (const auto& part : answer.parts) {
			text += part.getJson() + "\n";
			length += part.getFinalLength();
			elements += part.size();
		}
		code = answer.code;
	}

	bool operator==(const CrustaceanStatement&) const = default;
};

void crustaceanCompare(const CrustaceanStatement& upstream, const CrustaceanStatement& ported);

template <class Ported, class Upstream>
auto crustaceanAgreed(int* number, Ported ported, Upstream upstream) {
#ifdef CRUSTACEAN_SHADOW
	uint64_t chance = deterministicRandom()->peek();
	crustaceanCompare(CrustaceanStatement::of(*number, upstream), CrustaceanStatement::of(*number, ported));
	ASSERT(chance == deterministicRandom()->peek());
#endif
	return ported(number);
}

template <class Ported, class Upstream>
auto crustaceanAgreed(Ported ported, Upstream upstream) {
	int unused = 0;
	return crustaceanAgreed(
	    &unused, [&](int*) { return ported(); }, [&](int*) { return upstream(); });
}

template <class Ported, class Upstream>
CrustaceanParts crustaceanAgreedParts(Ported ported, Upstream upstream) {
#ifdef CRUSTACEAN_SHADOW
	uint64_t chance = deterministicRandom()->peek();
	auto spoken = [](auto describe) {
		return [describe](int* number) {
			CrustaceanParts answer = describe();
			*number = answer.number;
			return answer;
		};
	};
	crustaceanCompare(CrustaceanStatement::of(0, spoken(upstream)), CrustaceanStatement::of(0, spoken(ported)));
	ASSERT(chance == deterministicRandom()->peek());
#endif
	return ported();
}
