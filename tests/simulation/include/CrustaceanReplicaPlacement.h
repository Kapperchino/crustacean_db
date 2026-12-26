#pragma once
#include "CrustaceanBytes.h"
#include "fdbrpc/Replication.h"
#include "flow/serialize.h"

struct CrustaceanTeamAttribute {
	CrustaceanKey name, value;
	int32_t known;
};
struct CrustaceanSite {
	const CrustaceanTeamAttribute* attributes;
	size_t count;
};
struct CrustaceanSites {
	const CrustaceanSite* sites;
	size_t count;
};
struct CrustaceanChooser {
	void* context;
	void (*choose)(void* context, size_t place);
};
extern "C" void crustacean_replicas_select(CrustaceanSites, CrustaceanKey policy, CrustaceanChooser);

inline std::vector<CrustaceanTeamAttribute> crustaceanAttributes(const LocalityData& locality) {
	std::vector<CrustaceanTeamAttribute> attributes;
	for (const auto& [name, value] : locality._data) {
		attributes.push_back(
		    { toCrustacean(name), value.present() ? toCrustacean(value.get()) : CrustaceanKey{}, value.present() });
	}
	return attributes;
}

inline Standalone<StringRef> crustaceanPolicy(Reference<IReplicationPolicy> policy) {
	BinaryWriter writer(AssumeVersion(g_network->protocolVersion()));
	serializeReplicationPolicy(writer, policy);
	return writer.toValue();
}

inline std::vector<size_t> crustaceanSelectReplicas(const std::vector<LocalityData>& localities,
                                                    Reference<IReplicationPolicy> policy) {
	std::vector<std::vector<CrustaceanTeamAttribute>> attributes;
	for (const auto& locality : localities) {
		attributes.push_back(crustaceanAttributes(locality));
	}
	std::vector<CrustaceanSite> sites;
	for (const auto& known : attributes) {
		sites.push_back({ known.data(), known.size() });
	}
	const auto encoded = crustaceanPolicy(policy);
	std::vector<size_t> places;
	crustacean_replicas_select({ sites.data(), sites.size() },
	                           toCrustacean(encoded),
	                           { &places, [](void* context, size_t place) {
		                            static_cast<std::vector<size_t>*>(context)->push_back(place);
	                            } });
	return places;
}
