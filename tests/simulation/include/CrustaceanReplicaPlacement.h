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
struct CrustaceanEntries {
	const int32_t* entries;
	size_t count;
};
struct CrustaceanChooser {
	void* context;
	void (*choose)(void* context, int32_t entry);
};
extern "C" {
void crustacean_atlas_clear(const void* owner);
void crustacean_atlas_add(const void* owner, CrustaceanSite);
int32_t crustacean_atlas_select(const void* owner, CrustaceanKey policy, CrustaceanEntries chosen, CrustaceanChooser);
}

class CrustaceanAtlas {
public:
	explicit CrustaceanAtlas(const LocalitySet* set) : set(set) { crustacean_atlas_clear(set); }
	~CrustaceanAtlas() { crustacean_atlas_clear(set); }
	CrustaceanAtlas(const CrustaceanAtlas&) = delete;
	CrustaceanAtlas& operator=(const CrustaceanAtlas&) = delete;

private:
	const LocalitySet* set;
};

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

inline LocalityEntry crustaceanAdd(LocalityMap<UID>* map, const LocalityData& locality, const UID* object) {
	const auto attributes = crustaceanAttributes(locality);
	crustacean_atlas_add(map, { attributes.data(), attributes.size() });
	return map->add(locality, object);
}

inline bool crustaceanSelect(const LocalitySet* set,
                             Reference<IReplicationPolicy> policy,
                             const std::vector<LocalityEntry>& chosen,
                             std::vector<LocalityEntry>& results) {
	const auto encoded = crustaceanPolicy(policy);
	std::vector<int32_t> entries;
	for (const auto& entry : chosen) {
		entries.push_back(entry._id);
	}
	const CrustaceanChooser chooser{ &results, [](void* context, int32_t entry) {
		                                static_cast<std::vector<LocalityEntry>*>(context)->emplace_back(entry);
	                                } };
	return crustacean_atlas_select(set, toCrustacean(encoded), { entries.data(), entries.size() }, chooser);
}
