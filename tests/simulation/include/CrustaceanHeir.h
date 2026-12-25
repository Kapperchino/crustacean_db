#pragma once

#include "CrustaceanLog.h"

struct CrustaceanLogId {
	uint64_t first, second;
	UID toId() const { return UID(first, second); }
};

struct CrustaceanRemnant {
	CrustaceanLogId id;
	uint64_t protocol;
	int32_t routerTags, stateTags;
	uint32_t spillType;
};

class CrustaceanLogHeir {
public:
	virtual ~CrustaceanLogHeir() {}
	virtual void adoptEncryption(Value mode) = 0;
	virtual Future<Void> passOn() { UNREACHABLE(); }
	virtual void revive(UID id, const CrustaceanRemnant&) = 0;
	virtual void rejoin(UID id) = 0;
	virtual Future<Void> abandoned() const = 0;
	virtual void resume(UID id) = 0;
	virtual void registerLogs() = 0;
};

extern "C" {
uint64_t crustacean_log_restore(const CrustaceanLogHandle*, CrustaceanLogHeir*, CrustaceanCompletion);
}
