#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/MultiVersionTransaction.h"

struct CrustaceanClientRelease {
	uint64_t protocol;
	bool isSupported;
	std::string name;
};

void crustaceanLoadFunctions(FdbCApi*, const std::string& path, bool isRemoved, int apiVersion);
std::vector<std::string> crustaceanLibraryCopies(const std::string& path, int threads, const std::string& folder);
CrustaceanClientRelease crustaceanRelease(const std::string& text);
std::string crustaceanThreadName(const std::string& release, int thread);
std::string crustaceanTraceIdentifier(const std::string& release, const std::string& base, int thread);
