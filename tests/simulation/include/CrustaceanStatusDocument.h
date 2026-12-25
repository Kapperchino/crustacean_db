#pragma once
#include <unordered_map>
#include "CrustaceanMetadata.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/LogSystemConfig.h"
#include "fdbserver/WorkerInterface.actor.h"

struct CrustaceanSection {
	Standalone<StringRef> text;
	int32_t elements, measured, number, code;

	static CrustaceanSection read(StringRef answer);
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
	void describe(int answer) { text = std::to_string(answer); }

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
