#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/CommitTransaction.h"

enum class CrustaceanAddressing : int32_t { Plain, Raw };

struct CrustaceanKeyLimits {
	size_t key, systemKey, tenantPrefix, value;
};

struct CrustaceanWriter {
	int32_t apiVersion;
	CrustaceanAddressing addressing;
	CrustaceanKey firstForbiddenKey;
	CrustaceanKeyLimits limits;
};

struct CrustaceanAtomic {
	uint32_t operation;
	size_t keyPadding, operandPadding;

	KeyRef key(KeyRef, Arena&) const;
	ValueRef operand(ValueRef, Arena&) const;
};

enum class CrustaceanOwnRight : int32_t {
	Nothing,
	IgnoreOwnWrites,
	ReadWithoutAhead,
	WriteWithoutConflict,
	AccessSystemKeys,
	ReadSystemKeys,
	LimitTime,
	LimitRetries,
	LogRetries,
	ShowOwnWritesInSnapshots,
	HideOwnWritesInSnapshots,
	UseDuringCommit,
	RelaxSpecialKeys,
	ChangeSpecialKeys,
	ReadUnreadable,
};

struct CrustaceanOwnGrant {
	CrustaceanOwnRight right;
	int64_t amount;
};

enum class CrustaceanNetworkRight : int32_t {
	Forward,
	UseOneVersion,
	CallBackOnClientThreads,
	AddLibrary,
	AddFutureLibrary,
	AddLibraries,
	RefuseLocalClient,
	TellVersions,
	ServeAnotherClient,
	RefuseOneVersion,
	UseThreads,
	KeepCopiesIn,
	NameTraces,
	ShareTraceNames,
	IgnoreFailures,
	FailIncompatible,
	RetainCopies,
};

struct CrustaceanNetworkGrant {
	CrustaceanNetworkRight right;
	int64_t amount;
};

CrustaceanKeyLimits crustaceanKeyLimits();
CrustaceanAtomic crustaceanAdmittedAtomic(const CrustaceanWriter&, uint32_t operation, KeyRef key, ValueRef operand);
void crustaceanAdmitSet(KeyRef key, ValueRef value, CrustaceanAddressing);
KeyRangeRef crustaceanShortened(KeyRangeRef keys);
size_t crustaceanLongestKey(KeyRef key, CrustaceanAddressing);

extern "C" {
uint32_t crustacean_admission_operation(uint32_t operation, int32_t apiVersion);
size_t crustacean_version_ring_find(const void* ring,
                                    int64_t (*held)(const void* ring, size_t place),
                                    size_t newest,
                                    size_t length,
                                    int64_t version);
}
CrustaceanOwnGrant crustaceanOwnGranted(int option, const Optional<StringRef>& value, bool isUsed);
CrustaceanNetworkGrant crustaceanNetworkGranted(int option,
                                                const Optional<StringRef>& value,
                                                bool servesOneVersion,
                                                bool isSetupBegun);
Optional<int64_t> crustaceanEnvironmentNumber(StringRef text);
