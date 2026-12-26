#pragma once
#include "CrustaceanBytes.h"
#include <string>
#include <vector>

struct CrustaceanClientLibrary {
	uint64_t protocol;
	int32_t loaded;
};

extern "C" {
int32_t crustacean_library_replaces(const CrustaceanClientLibrary* candidate, const CrustaceanClientLibrary* held);
int32_t crustacean_protocol_switches(int32_t known, uint64_t current, uint64_t next);
int32_t crustacean_option_values(CrustaceanKey text, uint8_t separator, CrustaceanCollector<CrustaceanKey>);
}

std::vector<std::string> crustaceanOptionValues(const std::string& text, char separator);
