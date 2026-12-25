#pragma once
#include "CrustaceanBytes.h"
#include "fdbserver/LogSystem.h"

struct CrustaceanPlacement;
struct CrustaceanAttribute {
	uint32_t server;
	int32_t present;
	CrustaceanKey name, value;
};
struct CrustaceanServers {
	CrustaceanKey policy;
	size_t count;
	const CrustaceanAttribute* attributes;
	size_t attributeCount;
};
struct CrustaceanIndexes {
	const int32_t* first;
	size_t count;
};
struct CrustaceanTags {
	const Tag* first;
	size_t count;
};
struct CrustaceanTag {
	uint8_t bytes[sizeof(Tag)];

	static CrustaceanTag from(Tag const& tag) {
		CrustaceanTag encoded;
		memcpy(&encoded, &tag, sizeof(tag));
		return encoded;
	}

	Tag decoded() const {
		Tag tag;
		memcpy(&tag, this, sizeof(tag));
		return tag;
	}
};
struct CrustaceanUid {
	uint64_t first, second;

	static CrustaceanUid from(UID const& id) { return { id.first(), id.second() }; }
};
struct CrustaceanTagCounts {
	int32_t routers, oldRouters, transactionState, oldTransactionState;
};
extern "C" {
CrustaceanPlacement* crustacean_placement_create(int8_t locality,
                                                 CrustaceanServers,
                                                 const CrustaceanIndexes* teams,
                                                 size_t teamCount);
void crustacean_placement_destroy(CrustaceanPlacement*);
int32_t crustacean_placement_preferred(const CrustaceanPlacement*, CrustaceanTag);
CrustaceanIndexes crustacean_placement_locate(CrustaceanPlacement*, CrustaceanTags);
int32_t crustacean_placement_is_enough(CrustaceanPlacement*, CrustaceanIndexes);
void crustacean_satellites_balance(CrustaceanServers,
                                   CrustaceanTagCounts,
                                   void* context,
                                   void (*emit)(void* context, size_t team, int32_t server));
}

class CrustaceanTopology : NonCopyable {
public:
	CrustaceanTopology(Reference<IReplicationPolicy> policy, std::vector<LocalityData> const& localities)
	  : count(localities.size()) {
		BinaryWriter writer(AssumeVersion(g_network->protocolVersion()));
		serializeReplicationPolicy(writer, policy);
		encoded = writer.toValue();
		for (size_t server = 0; server < localities.size(); server++) {
			for (auto const& [name, value] : localities[server]._data) {
				attributes.push_back({ uint32_t(server),
				                       value.present(),
				                       toCrustacean(name),
				                       toCrustacean(value.present() ? StringRef(value.get()) : StringRef()) });
			}
		}
	}

	CrustaceanServers view() const {
		return { toCrustacean(encoded), count, attributes.data(), attributes.size() };
	}

private:
	const size_t count;
	Standalone<StringRef> encoded;
	std::vector<CrustaceanAttribute> attributes;
};

class CrustaceanLogServers final : public LocalityGroup {
public:
	CrustaceanLogServers(LogSet const& logs, std::vector<LocalityData> const& localities) {
		std::vector<CrustaceanIndexes> teams;
		for (auto const& team : logs.satelliteTagLocations) {
			teams.push_back({ team.data(), team.size() });
		}
		CrustaceanTopology topology(logs.tLogPolicy, localities);
		placement = crustacean_placement_create(logs.locality, topology.view(), teams.data(), teams.size());
	}
	~CrustaceanLogServers() override { crustacean_placement_destroy(placement); }

	static CrustaceanPlacement* of(LogSet const& logs) {
		return static_cast<CrustaceanLogServers*>(logs.logServerSet.getPtr())->placement;
	}

private:
	CrustaceanPlacement* placement;
};
