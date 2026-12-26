#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"

enum class CrustaceanWishQuestion : int32_t {
	HasReadVersion,
	HasTenant,
	HasResolvedTenant,
	HasLog,
	HasNamedLog,
	HasLogOfOtherName,
	IsLockAware,
	LacksSharedVersions,
	HasFailed,
	HasIdempotencyId,
};

enum class CrustaceanRight : int32_t {
	Nothing,
	StartAtZero,
	RiskCausalReads,
	RiskCausalWrites,
	IncludePort,
	CommitOnFirstProxy,
	CheckWrites,
	CacheReads,
	LeaveReadsUncached,
	ReadNormally,
	ReadPatiently,
	ReadUrgently,
	ActImmediately,
	ActInBatch,
	AccessRawKeys,
	BypassStorageQuota,
	DumpMutations,
	NameAndStartLog,
	OpenLog,
	NameLog,
	KeepLog,
	StartLog,
	LimitLoggedFields,
	TraceRequests,
	LimitRetryDelay,
	LimitSize,
	IdentifyCommit,
	GenerateIdentity,
	KeepIdentity,
	WriteWhenLocked,
	ReadWhenLocked,
	KeepLock,
	GoFirstInBatch,
	UseProvisionalProxies,
	ReportConflictingKeys,
	Tag,
	TagWithThrottling,
	AdoptSpanParent,
	EstimateClearsExpensively,
	UseVersionCache,
	SkipVersionCache,
	AdoptToken,
	DropToken,
};

enum class CrustaceanWishRefusal : int32_t {
	NotRefused = -1,
	BadValue,
	ReadVersionKnown,
	LogNamedOtherwise,
	LogUnnamed,
	ProvisionalForTenant,
	RawForTenant,
	NoSharedVersions,
	BadIdempotencyId,
};

struct CrustaceanGrant {
	CrustaceanRight right;
	int64_t amount;
};

struct CrustaceanVerdict {
	CrustaceanGrant grant;
	CrustaceanWishRefusal refusal;
	CrustaceanOutcome outcome;
};

struct CrustaceanWishStanding {
	const void* transaction;
	int32_t (*holds)(const void*, CrustaceanWishQuestion);
};

struct CrustaceanWishValue {
	int32_t isPresent;
	CrustaceanKey value;
};

inline CrustaceanWishValue toWishValue(const Optional<StringRef>& value) {
	return { value.present(), toCrustacean(value.orDefault(StringRef())) };
}

CrustaceanVerdict crustaceanGranted(int option,
                                    const Optional<StringRef>& value,
                                    CrustaceanWishStanding,
                                    int64_t largestSize);
int64_t crustaceanOptionNumber(const Optional<StringRef>& value, int64_t least, int64_t most);
