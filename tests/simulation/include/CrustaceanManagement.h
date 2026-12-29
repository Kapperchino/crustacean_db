#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ManagementAPI.actor.h"
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

struct CrustaceanManagementId {
	uint64_t part[2];
};
struct CrustaceanManagementAddresses {
	const CrustaceanAddress* first;
	size_t count;
};
struct CrustaceanManagementNames {
	const CrustaceanKey* first;
	size_t count;
};
struct CrustaceanManagementSetting {
	CrustaceanKey key, value;
};
struct CrustaceanManagementSettings {
	const CrustaceanManagementSetting* first;
	size_t count;
};
struct CrustaceanManagementClass {
	int16_t kind, source;
};
enum class CrustaceanExclusionSubject : int32_t { Servers, Localities, EveryLocality };
enum class CrustaceanExclusionRoute : int32_t { Special, Direct };
enum class CrustaceanLockChange : int32_t { Lock, Unlock, Check };
struct CrustaceanExclusionOrder {
	CrustaceanManagementAddresses servers;
	CrustaceanManagementNames localities;
	CrustaceanExclusionSubject subject;
	int32_t failed;
};

struct CrustaceanChangeAssignment {
	CrustaceanAddress address;
	CrustaceanManagementClass role;
};
struct CrustaceanChangePlan {
	int32_t old, automatic, desired;
};
struct CrustaceanChangeTuning {
	const CrustaceanChangeAssignment* assignments;
	size_t count;
	CrustaceanKey replication;
	CrustaceanChangePlan logs, commitProxies, grvProxies, resolvers;
};

using CrustaceanKeepSetting = void (*)(void* settings, CrustaceanManagementSetting);

struct CrustaceanSteward;

extern "C" {
uint64_t crustacean_management_force_recovery(CrustaceanSteward*, CrustaceanCompletion);
uint64_t crustacean_management_audit(CrustaceanSteward*, int32_t kind, CrustaceanSpan range, CrustaceanCompletion);
uint64_t crustacean_management_cancel_audit(CrustaceanSteward*, int32_t kind, CrustaceanManagementId, CrustaceanCompletion);
int32_t crustacean_management_encryption_suits(int32_t encryption, int32_t tenancy);
int32_t crustacean_management_tenancy_may_become(int32_t old, int32_t next);
uint64_t crustacean_management_change_lock(CrustaceanBackupTransaction*,
                                           CrustaceanManagementId,
                                           CrustaceanLockChange,
                                           CrustaceanCompletion);
uint64_t crustacean_management_lock_database(DatabaseContext*, CrustaceanManagementId, CrustaceanCompletion);
uint64_t crustacean_management_unlock_database(DatabaseContext*, CrustaceanManagementId, CrustaceanCompletion);
uint64_t crustacean_management_update_feed(CrustaceanBackupTransaction*,
                                           CrustaceanKey id,
                                           int32_t change,
                                           CrustaceanSpan,
                                           CrustaceanCompletion);
uint64_t crustacean_management_update_feed_everywhere(DatabaseContext*,
                                                      CrustaceanKey id,
                                                      int32_t change,
                                                      CrustaceanSpan,
                                                      CrustaceanCompletion);
uint64_t crustacean_management_announce_zone(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_begin_zone(DatabaseContext*,
                                          CrustaceanKey zone,
                                          double seconds,
                                          int32_t spoken,
                                          CrustaceanCompletion);
uint64_t crustacean_management_end_zone(DatabaseContext*, int32_t spoken, int32_t everyFailure, CrustaceanCompletion);
uint64_t crustacean_management_set_distribution(DatabaseContext*, int32_t mode, CrustaceanCompletion);
uint64_t crustacean_management_disable_time_keeper(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_advance(DatabaseContext*, int64_t target, CrustaceanCompletion);
uint64_t crustacean_management_await_replication(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_reach_primary(DatabaseContext*, CrustaceanKey id, CrustaceanCompletion);
uint64_t crustacean_management_exclude(CrustaceanBackupTransaction*,
                                       const CrustaceanExclusionOrder*,
                                       CrustaceanCompletion);
uint64_t crustacean_management_exclude_everywhere(DatabaseContext*,
                                                  CrustaceanExclusionRoute,
                                                  const CrustaceanExclusionOrder*,
                                                  CrustaceanCompletion);
uint64_t crustacean_management_include(DatabaseContext*,
                                       CrustaceanExclusionRoute,
                                       const CrustaceanExclusionOrder*,
                                       CrustaceanCompletion);
uint64_t crustacean_management_servers(CrustaceanBackupTransaction*, int32_t failed, CrustaceanCompletion);
uint64_t crustacean_management_localities(CrustaceanBackupTransaction*, int32_t failed, CrustaceanCompletion);
uint64_t crustacean_management_all_servers(CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_management_all_servers_anywhere(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_all_localities(CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_management_all_localities_anywhere(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_await_exclusion(DatabaseContext*,
                                               CrustaceanManagementAddresses,
                                               int32_t untilExcluded,
                                               CrustaceanCompletion);
uint64_t crustacean_management_workers(CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_management_all_workers(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_reassign(DatabaseContext*,
                                        CrustaceanAddress,
                                        CrustaceanManagementClass,
                                        CrustaceanCompletion);
uint64_t crustacean_management_change(DatabaseContext*,
                                      CrustaceanManagementSettings,
                                      int32_t forced,
                                      CrustaceanCompletion);
uint64_t crustacean_management_tune(DatabaseContext*, const CrustaceanChangeTuning*, CrustaceanCompletion);
uint64_t crustacean_management_idempotency_status(DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_management_clean_idempotency(DatabaseContext*, double leastAge, CrustaceanCompletion);
CrustaceanOutcome crustacean_management_settings(CrustaceanKey mode, void* kept, CrustaceanKeepSetting);
CrustaceanOutcome crustacean_management_build(CrustaceanManagementNames modes,
                                              CrustaceanManagementSettings known,
                                              void* kept,
                                              CrustaceanKeepSetting);
}

template <class T>
T crustaceanTakeResult(uint64_t value) {
	std::unique_ptr<T> result(reinterpret_cast<T*>(value));
	return std::move(*result);
}
template <class T>
struct CrustaceanDecoded<std::vector<T>> {
	static std::vector<T> decode(uint64_t value) { return crustaceanTakeResult<std::vector<T>>(value); }
};
template <class T>
struct CrustaceanDecoded<std::set<T>> {
	static std::set<T> decode(uint64_t value) { return crustaceanTakeResult<std::set<T>>(value); }
};

template <class T, class Start, class... Arguments>
Future<T> crustaceanManaged(Start start, Arguments... arguments) {
	return CrustaceanActor<T>::run([&](CrustaceanCompletion completion) { return start(arguments..., completion); });
}

inline CrustaceanManagementId toManagementId(UID id) {
	return { { id.first(), id.second() } };
}
inline CrustaceanSpan toManagementSpan(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
inline CrustaceanAddress toManagementServer(const AddressExclusion& server) {
	return toCrustacean(NetworkAddress(server.ip, uint16_t(server.port), true, false));
}
inline Standalone<StringRef>* toKeptText(const Optional<Value>& text) {
	return text.present() ? new Standalone<StringRef>(text.get()) : nullptr;
}
inline std::vector<CrustaceanManagementSetting> toManagementSettings(std::map<std::string, std::string> const& settings) {
	std::vector<CrustaceanManagementSetting> result;
	for (const auto& [key, value] : settings) {
		result.push_back({ toCrustacean(StringRef(key)), toCrustacean(StringRef(value)) });
	}
	return result;
}
inline CrustaceanExclusionRoute exclusionRoute(const Database& database) {
	return database->apiVersionAtLeast(700) ? CrustaceanExclusionRoute::Special : CrustaceanExclusionRoute::Direct;
}

template <class Servers>
std::vector<CrustaceanAddress> toManagementAddresses(const Servers& servers) {
	std::vector<CrustaceanAddress> result;
	for (const AddressExclusion& server : servers) {
		result.push_back(toManagementServer(server));
	}
	return result;
}
template <class Names>
std::vector<CrustaceanKey> toManagementNames(const Names& names) {
	std::vector<CrustaceanKey> result;
	for (const auto& name : names) {
		result.push_back(toCrustacean(StringRef(name)));
	}
	return result;
}

template <class T, class Start, class Target, class... Arguments>
Future<T> crustaceanExcluded(Start start,
                             Target target,
                             const std::vector<AddressExclusion>& servers,
                             bool failed,
                             Arguments... arguments) {
	const std::vector<CrustaceanAddress> addresses = toManagementAddresses(servers);
	const CrustaceanExclusionOrder order{
		{ addresses.data(), addresses.size() }, {}, CrustaceanExclusionSubject::Servers, failed
	};
	return crustaceanManaged<T>(start, target, arguments..., &order);
}
template <class T, class Start, class Target, class Names, class... Arguments>
Future<T> crustaceanExcludedPlaces(Start start,
                                   Target target,
                                   const Names& localities,
                                   CrustaceanExclusionSubject subject,
                                   bool failed,
                                   Arguments... arguments) {
	const std::vector<CrustaceanKey> names = toManagementNames(localities);
	const CrustaceanExclusionOrder order{ {}, { names.data(), names.size() }, subject, failed };
	return crustaceanManaged<T>(start, target, arguments..., &order);
}

AddressExclusion toExclusion(const CrustaceanAddress&);
extern "C" CrustaceanAddress crustacean_exclusion_parsed(CrustaceanKey text);
NetworkAddress toNetworkAddress(const CrustaceanAddress&);

void crustaceanKeepSetting(void* settings, CrustaceanManagementSetting);

Future<Void> crustaceanForceRecovery(Reference<IClusterConnectionRecord> cluster, Key dcId);
Future<UID> crustaceanAudit(Reference<IClusterConnectionRecord> cluster,
                            KeyRange range,
                            AuditType type,
                            KeyValueStoreType engine,
                            double seconds);
Future<UID> crustaceanCancelAudit(Reference<IClusterConnectionRecord> cluster, AuditType type, UID id, double seconds);
