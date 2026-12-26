#pragma once
#include "CrustaceanWiggle.h"
#include "fdbserver/WorkerInterface.actor.h"

enum class CrustaceanEnlistRole : int32_t { Server, Twin };
enum class CrustaceanEnlistStore : int32_t { Usual, Twin, Perpetual };
enum class CrustaceanEnlistAftermath : int32_t { Continuing, Destroyed };
struct CrustaceanEnlistPreference {
	int32_t migration;
	CrustaceanTeamAnswer hasPerpetual, suits;
};
struct CrustaceanEnlistAttribute {
	CrustaceanKey text;
	CrustaceanTeamAnswer isPresent;
};
struct CrustaceanEnlistWorker {
	CrustaceanTeamAddress home;
	CrustaceanKey id, address, locality;
	CrustaceanEnlistAttribute datacenter, hall;
};
struct CrustaceanEnlistTenant {
	CrustaceanTeamResident resident;
	CrustaceanKey address;
};
struct CrustaceanEnlistHired {
	CrustaceanOutcome outcome;
	CrustaceanServer server;
	int64_t version;
};
struct CrustaceanEnlistOrder {
	CrustaceanServer request, interface;
	CrustaceanEnlistStore store;
	CrustaceanTeamAnswer hasPartner;
	CrustaceanServer partner;
	int64_t version;
};
struct CrustaceanEnlistMuster {
	int32_t twinTarget, healthyTeams;
	size_t datacenters;
};
struct CrustaceanEnlistOffice {
	void* context;
	RecruitStorageReply* candidate;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	double retry, twin;
	void (*release)(void*);
	int32_t (*openings)(void*);
	void (*setOpenings)(void*, int32_t);
	CrustaceanTeamAnswer (*admits)(void*, const RecruitStorageReply*);
	CrustaceanServer (*uniqueId)();
	void (*reserve)(void*, const RecruitStorageReply*, CrustaceanServer);
	void (*dismiss)(void*, const RecruitStorageReply*, CrustaceanServer);
	CrustaceanEnlistPreference (*preference)(void*, const RecruitStorageReply*);
	void (*storeName)(void*, CrustaceanEnlistStore, CrustaceanCollector<CrustaceanKey>);
	CrustaceanOperation* (*hire)(void*, const RecruitStorageReply*, CrustaceanEnlistOrder);
	CrustaceanTeamAnswer (*knows)(void*, CrustaceanServer);
	void (*add)(void*, const RecruitStorageReply*, const ErrorOr<InitializeStorageReply>*);
	void (*stopWaiting)(void*);
	void (*recruitAgain)(void*);
};
struct CrustaceanEnlistBoard {
	void* collection;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	double idleDelay;
	void (*topic)(void*, CrustaceanCollector<CrustaceanKey>);
	int32_t (*openings)(void*);
	CrustaceanOperation* (*openingsChanged)(void*);
	CrustaceanEnlistRole (*role)(void*);
};
struct CrustaceanEnlistAgency {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	double checkInterval, spinDelay;
	void (*release)(void*);
	void (*tenants)(void*, CrustaceanCollector<CrustaceanEnlistTenant>);
	void (*recruiting)(void*, CrustaceanCollector<CrustaceanTeamAddress>);
	void (*excluded)(void*, CrustaceanCollector<CrustaceanTeamAddress>);
	void (*invalid)(void*, CrustaceanCollector<CrustaceanTeamAddress>);
	void (*name)(CrustaceanTeamAddress, CrustaceanCollector<CrustaceanKey>);
	CrustaceanEnlistMuster (*muster)(void*);
	CrustaceanTwins (*twins)(void*, int32_t missing);
	void (*setRole)(void*, CrustaceanEnlistRole);
	CrustaceanOperation* (*ready)(void*);
	CrustaceanOperation* (*call)(void*, const CrustaceanTeamAddress*, size_t, CrustaceanTeamAnswer critical);
	CrustaceanOperation* (*controllerChanged)(void*);
	CrustaceanOperation* (*healthChanged)(void*);
	CrustaceanOperation* (*restarted)(void*);
	void (*enlist)(void*, const RecruitStorageReply*, CrustaceanEnlistRole, const void* pairing);
	CrustaceanWiggleFound (*doomedTwin)(void*, size_t place);
	CrustaceanEnlistAftermath (*killTwin)(void*, size_t place);
};

extern "C" {
uint64_t crustacean_enlisting_run(CrustaceanEnlistOffice,
                                  CrustaceanEnlistRole,
                                  const void* pairing,
                                  CrustaceanCompletion);
uint64_t crustacean_enlisting_keep_posted(CrustaceanEnlistBoard, CrustaceanCompletion);
uint64_t crustacean_enlisting_recruit(CrustaceanEnlistAgency, CrustaceanCompletion);
}

inline uint64_t encode(const RecruitStorageReply& candidate) {
	return reinterpret_cast<uint64_t>(new RecruitStorageReply(candidate));
}
inline uint64_t encode(const ErrorOr<InitializeStorageReply>& hired) {
	return reinterpret_cast<uint64_t>(new ErrorOr<InitializeStorageReply>(hired));
}
inline CrustaceanKey crustaceanEnlistText(StringRef text) {
	return { text.begin(), size_t(text.size()) };
}
inline AddressExclusion crustaceanHome(const NetworkAddress& address) {
	return AddressExclusion(address.ip, address.port);
}

struct CrustaceanEnlistOfficeContext {
	DDTeamCollection* collection;
	const DDEnabledState* enabled;
	Optional<InitializeStorageRequest> request;
};
struct CrustaceanEnlistAgencyContext {
	DDTeamCollection* collection;
	Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> controller;
	const DDEnabledState* enabled;
	Optional<RecruitStorageRequest> lastRequest;
};
