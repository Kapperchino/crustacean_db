#pragma once
#include "CrustaceanBytes.h"
#include <string>
#include <vector>

struct CrustaceanClientLibrary {
	uint64_t protocol;
	int32_t loaded;
};

enum class CrustaceanNetworkRoute : int32_t { Direct, ThroughLibraries };

enum class CrustaceanQueryVerdict : int32_t { Ignored, Cancelled, Reported, Fatal };

extern "C" {
int32_t crustacean_network_route(size_t libraries,
                                 int32_t isDisabled,
                                 int32_t isForbidden,
                                 CrustaceanNetworkRoute* route);
uint64_t crustacean_transport_id(uint32_t high, uint32_t low);
CrustaceanQueryVerdict crustacean_failed_query(int32_t initialization, int32_t code);
int32_t crustacean_library_replaces(const CrustaceanClientLibrary* candidate, const CrustaceanClientLibrary* held);
int32_t crustacean_protocol_switches(int32_t known, uint64_t current, uint64_t next);
int32_t crustacean_option_values(CrustaceanKey text, uint8_t separator, CrustaceanCollector<CrustaceanKey>);
}

std::vector<std::string> crustaceanOptionValues(const std::string& text, char separator);
