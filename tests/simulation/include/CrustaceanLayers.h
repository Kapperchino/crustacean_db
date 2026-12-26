#pragma once
#include "CrustaceanMarks.h"
#include "fdbclient/JSONDoc.h"

json_spirit::mObject crustaceanMerged(const json_spirit::mObject& target, const json_spirit::mObject& source);
json_spirit::mObject crustaceanCleaned(const json_spirit::mObject& document);
Value crustaceanWire(const json_spirit::mObject& document);
json_spirit::mObject crustaceanUnwire(StringRef wire);
json_spirit::mObject crustaceanLayers();

template <class Upstream>
void crustaceanReplace(json_spirit::mObject& document, json_spirit::mObject ported, Upstream upstream) {
#ifdef CRUSTACEAN_SHADOW
	upstream(document);
	ASSERT(crustaceanWire(document) == crustaceanWire(ported));
#endif
	document = std::move(ported);
}
