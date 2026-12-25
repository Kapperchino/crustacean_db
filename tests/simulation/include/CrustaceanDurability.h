#pragma once
#include "CrustaceanPlacement.h"

struct CrustaceanLocked {
	Version end, knownCommitted;
};
struct CrustaceanInquest {
	UID id;
	int32_t replication, antiQuorum;
	const CrustaceanLocked* replies;
	size_t count;
	Version epochEnd, previousEnd;
};
struct CrustaceanUnconfirmed {
	Version version, previous;
	const uint16_t* sentTo;
	size_t count;
};
struct CrustaceanWitness {
	uint16_t place;
	const CrustaceanUnconfirmed* unconfirmed;
	size_t count;
};
struct CrustaceanWitnesses {
	const CrustaceanWitness* first;
	size_t count;
};
extern "C" {
CrustaceanLocked crustacean_durable(const CrustaceanPlacement*, CrustaceanInquest);
Version crustacean_recoverable(const CrustaceanWitnesses* groups,
                               size_t groupCount,
                               Version knownCommitted,
                               Version durable,
                               uint16_t lastPlace);
}

using CrustaceanLockResults = std::vector<TLogLockResult>;

Optional<std::tuple<Version, Version, CrustaceanLockResults>> crustaceanDurable(
    UID dbgid,
    LogSet const& logs,
    std::vector<Optional<TLogLockResult>> const& replies,
    Version epochEnd,
    Optional<Version> previousEnd);

Version crustaceanRecoverable(std::vector<std::tuple<int, CrustaceanLockResults>> const& groups,
                              std::vector<std::vector<uint16_t>> const& places,
                              Version durable,
                              Version knownCommitted,
                              uint16_t lastPlace);
