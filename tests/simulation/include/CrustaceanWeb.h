#pragma once
#include "CrustaceanBackup.h"
#include "CrustaceanFlow.h"
#include "fdbclient/RESTUtils.h"
#include "fdbrpc/HTTP.h"

struct CrustaceanRestKnobs {
	int32_t pooledConnections, connectTries, connectSeconds, connectionSeconds, requestTries, requestSeconds, detail,
	    allowsOpenConnections;
};

struct CrustaceanRestAddress {
	int32_t isSecure;
	CrustaceanKey host, service, resource, parameters;
};

inline CrustaceanKey textOf(const std::string& text) {
	return toCrustacean(StringRef(text));
}

inline CrustaceanKey labelOf(const Optional<std::string>& text) {
	return text.present() ? CrustaceanKey{ reinterpret_cast<const uint8_t*>(text.get().data()), text.get().size() }
	                      : CrustaceanKey{ nullptr, 0 };
}

inline std::vector<CrustaceanKey> pairsOf(const HTTP::Headers& headers) {
	std::vector<CrustaceanKey> pairs;
	for (const auto& [name, value] : headers) {
		pairs.push_back(textOf(name));
		pairs.push_back(textOf(value));
	}
	return pairs;
}

extern "C" {
CrustaceanRestKnobs crustacean_rest_knobs();
CrustaceanOutcome crustacean_rest_url_read(CrustaceanKey url,
                                           CrustaceanRestKnobs knobs,
                                           void (*take)(void*, CrustaceanRestAddress),
                                           void* context);
}
