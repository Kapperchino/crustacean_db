#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/FDBTypes.h"
#include "CrustaceanMarks.h"
#include "fdbclient/JSONDoc.h"

json_spirit::mObject crustaceanMerged(const json_spirit::mObject& target, const json_spirit::mObject& source);
json_spirit::mObject crustaceanCleaned(const json_spirit::mObject& document);
Value crustaceanWire(const json_spirit::mObject& document);
json_spirit::mObject crustaceanUnwire(StringRef wire);
json_spirit::mObject crustaceanLayers();

struct CrustaceanVersionClient {
	uint64_t protocol;
	std::string release;
	int32_t thread;
};

struct CrustaceanVersionsReport {
	int32_t phase, failure;
	std::string record;
	Optional<uint64_t> protocol;
	std::vector<CrustaceanVersionClient> clients;
	Optional<json_spirit::mObject> database;
	int32_t databaseFailure;

	json_spirit::mObject document() const;
};

template <class Upstream>
void crustaceanReplace(json_spirit::mObject& document, json_spirit::mObject ported, Upstream upstream) {
#ifdef CRUSTACEAN_SHADOW
	upstream(document);
	ASSERT(crustaceanWire(document) == crustaceanWire(ported));
#endif
	document = std::move(ported);
}
