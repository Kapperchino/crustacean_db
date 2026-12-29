#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "CrustaceanPlacement.h"

struct CrustaceanLagLimits {
	int64_t soft, hard;
};
struct CrustaceanQueueLimits {
	int64_t target, spring;
};
struct CrustaceanReadAdmission {
	double strainedBelow, leastChance;
};
struct CrustaceanTagTenure {
	Version until;
	CrustaceanTag tag;
};
struct CrustaceanPop {
	Version version, everyTagAfter;
	uint32_t everyTag;
};
struct CrustaceanPopped {
	size_t held;
	Version everyTagAfter;
};

extern "C" {
double crustacean_storage_rate(const uint64_t server[2], double reported, int64_t lag, CrustaceanLagLimits);
double crustacean_storage_penalty(int64_t queued, double rate, CrustaceanQueueLimits);
int32_t crustacean_storage_refuses(double rate, CrustaceanReadAdmission);
int32_t crustacean_storage_answers_client(int32_t code);
CrustaceanPopped crustacean_storage_pop(CrustaceanPop,
                                        CrustaceanItems<CrustaceanTagTenure> held,
                                        CrustaceanItems<CrustaceanTagTenure> every,
                                        CrustaceanTag current,
                                        CrustaceanCollector<CrustaceanTag> popped);
}

inline std::vector<CrustaceanTagTenure> toTenures(const std::vector<std::pair<Version, Tag>>& history) {
	std::vector<CrustaceanTagTenure> tenures;
	for (const auto& [until, tag] : history) {
		tenures.push_back({ until, CrustaceanTag::from(tag) });
	}
	return tenures;
}
