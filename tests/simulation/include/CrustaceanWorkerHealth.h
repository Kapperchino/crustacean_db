#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanFlow.h"
#include "CrustaceanItems.h"
#include "fdbserver/WorkerInterface.actor.h"
#include <deque>
#include <functional>

enum class CrustaceanWorkerPost : int32_t { Master, Proxy, Resolver, Singleton, Log, Router };
enum class CrustaceanWorkerQuarter : int32_t { Primary, Satellite, Remote, RemoteRouters };

using CrustaceanWorkerDoor = std::function<NetworkAddressList()>;

struct CrustaceanWorkerResident {
	const CrustaceanWorkerDoor* door;
	CrustaceanWorkerPost post;
	int32_t inMasterDataCenter, isLocal, locality;
};
struct CrustaceanWorkerPeer {
	CrustaceanAddress address;
	double lastLogged, lastConnected;
	int32_t timeouts, failedConnections;
	uint64_t samples;
	double least, most, mean, median, near, satellite;
};
struct CrustaceanWorkerRound {
	CrustaceanReignContact worker;
	CrustaceanReignItems<CrustaceanWorkerResident> residents;
	CrustaceanReignItems<CrustaceanWorkerPeer> peers;
	CrustaceanReignItems<CrustaceanAddress> closed;
};
struct CrustaceanWorkerBearings {
	int32_t recoveryState, extensive, controllerKnown;
};
struct CrustaceanWorkerLimits {
	double interval, timeoutShare;
	double nearPercentile, nearLatency, satellitePercentile, satelliteLatency;
	int32_t samples, failedConnections, reportsClosedPeers;
};
struct CrustaceanWorkerAddresses {
	const CrustaceanAddress* first;
	size_t count;
};

class CrustaceanWorkerOutlook : NonCopyable {
public:
	using Controller = Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const>;
	using Database = Reference<AsyncVar<ServerDBInfo> const>;

	CrustaceanWorkerOutlook(Controller controller,
	                        NetworkAddressList worker,
	                        Database database,
	                        Reference<AsyncVar<bool>> extensive)
	  : controller(controller), worker(worker), database(database), extensive(extensive) {}

	CrustaceanWorkerBearings bearings() const;
	void survey(void* receiver, void (*receive)(void* receiver, const CrustaceanWorkerRound&)) const;
	void send(UpdateWorkerHealthRequest) const;
	Future<Void> changed() const;

private:
	Controller controller;
	NetworkAddressList worker;
	Database database;
	Reference<AsyncVar<bool>> extensive;
};

bool crustaceanWorkerLivesIn(CrustaceanWorkerQuarter, const NetworkAddress&, const ServerDBInfo&);
Future<Void> crustaceanWorkerWatchPeers(CrustaceanWorkerOutlook::Controller,
                                        NetworkAddressList worker,
                                        CrustaceanWorkerOutlook::Database,
                                        Reference<AsyncVar<bool>> extensive);
