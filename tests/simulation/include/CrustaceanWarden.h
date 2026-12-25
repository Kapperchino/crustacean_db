#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanAttempt.h"
#include "CrustaceanItems.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanHealthReport {
	CrustaceanAddress worker;
	CrustaceanReignItems<CrustaceanAddress> degraded, disconnected, recovered;
};
struct CrustaceanSurroundings {
	CrustaceanReignItems<CrustaceanAddress> core, satelliteLogs, remoteRouters, satellites, remote;
	int32_t usableRegions, controllerWithdrawn;
};
struct CrustaceanLimits {
	double complaintLifetime, minimumAge, recoveryWindow, upTime;
	int32_t fewestComplainers, mostComplainers;
	int32_t watchSatellites, satelliteComplainers, satelliteServers, watchRouters;
	int32_t exclusions, fewestForFailover, mostForFailover;
	int32_t recoveries, dismissExcluded, recover, failOver;
};
struct CrustaceanBriefing {
	CrustaceanSurroundings surroundings;
	CrustaceanLimits limits;
};
struct CrustaceanReignStation {
	void* context;
	int32_t (*patient)(void* context);
	void (*brief)(void* context, void* receiver, void (*receive)(void* receiver, const CrustaceanBriefing&));
	void (*reconsider)(void* context);
	void (*forceRecovery)(void* context);
	int32_t (*failOver)(void* context);
};
struct CrustaceanRounds {
	double workers, remoteDelay, remote;
	int32_t laps;
};
struct CrustaceanSharedWarden;

extern "C" {
const CrustaceanSharedWarden* crustacean_warden_create();
void crustacean_warden_drop(const CrustaceanSharedWarden*);
void crustacean_warden_record(const CrustaceanSharedWarden*, const CrustaceanHealthReport&, double now);
void crustacean_warden_note_recovery(const CrustaceanSharedWarden*, double now);
int32_t crustacean_warden_excludes(const CrustaceanSharedWarden*, CrustaceanReignItems<CrustaceanAddress> server);
int32_t crustacean_warden_remote_is_healthy(const CrustaceanSharedWarden*, const CrustaceanSurroundings&);
uint64_t crustacean_warden_watch_workers(const CrustaceanSharedWarden*,
                                         CrustaceanReignStation,
                                         const CrustaceanRounds&,
                                         CrustaceanCompletion);
uint64_t crustacean_warden_watch_remote(const CrustaceanSharedWarden*,
                                        CrustaceanReignStation,
                                        const CrustaceanRounds&,
                                        CrustaceanCompletion);
}

class CrustaceanWarden : NonCopyable {
public:
	static CrustaceanWarden& of(ClusterControllerData&);

	explicit CrustaceanWarden(ClusterControllerData&);
	~CrustaceanWarden();

	void record(const UpdateWorkerHealthRequest&);
	void noteRecovery();
	bool excludes(const NetworkAddressList&) const;
	bool remoteIsHealthy() const;
	Future<Void> watchWorkers();
	Future<Void> watchRemote();

private:
	template <class Visit>
	void survey(Visit visit) const;
	CrustaceanLimits limits() const;
	CrustaceanReignStation station();
	void failOver();

	ClusterControllerData& cluster;
	const CrustaceanSharedWarden* warden;
};
