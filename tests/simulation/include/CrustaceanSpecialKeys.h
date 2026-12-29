#pragma once
#include "CrustaceanManagement.h"
#include "fdbclient/SpecialKeySpace.actor.h"

enum class CrustaceanSpecialModule : int32_t {
	ExcludedServers = 0,
	FailedServers = 1,
	ExcludedLocalities = 2,
	FailedLocalities = 3,
	ExclusionInProgress = 4,
	ProcessClass = 5,
	ProcessClassSource = 6,
	Lock = 7,
	ConsistencyCheck = 8,
	Coordinators = 9,
	AutomaticCoordinators = 10,
	LeastCommitVersion = 11,
	VersionEpoch = 12,
	Maintenance = 13,
	DataDistribution = 14,
	Options = 15,
	ShardMetrics = 16,
	GlobalConfiguration = 17,
	Profiling = 18,
	Workers = 19,
	Lineage = 20,
	Health = 21,
};

Future<RangeResult> crustaceanSpecialRange(SpecialKeySpace* space,
                                           ReadYourWritesTransaction* ryw,
                                           const KeySelector& begin,
                                           const KeySelector& end,
                                           GetRangeLimits limits,
                                           Reverse reverse);
Future<Void> crustaceanSpecialCommit(SpecialKeySpace* space, ReadYourWritesTransaction* ryw);
SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRef& key,
                                               const ValueRef& value);
SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRef& key);
SpecialKeyRangeRWImpl* crustaceanSpecialWriter(SpecialKeySpace* space,
                                               ReadYourWritesTransaction* ryw,
                                               const KeyRangeRef& range);
RangeResult crustaceanSpecialOverlay(ReadYourWritesTransaction* ryw, const KeyRangeRef& range, const RangeResult& stored);
Future<RangeResult> crustaceanModuleRange(CrustaceanSpecialModule module,
                                          ReadYourWritesTransaction* ryw,
                                          const KeyRangeRef& range);
Future<RangeResult> crustaceanTenantRange(ReadYourWritesTransaction* ryw, const KeyRangeRef& range, int rows);
Future<Optional<std::string>> crustaceanTenantCommit(ReadYourWritesTransaction* ryw, const KeyRangeRef& range);
Future<Optional<std::string>> crustaceanModuleCommit(CrustaceanSpecialModule module, ReadYourWritesTransaction* ryw);
