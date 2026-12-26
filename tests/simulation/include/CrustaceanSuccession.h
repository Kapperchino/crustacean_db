#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/MonitorLeader.h"

class CrustaceanSuccessionDesk {
public:
	virtual ~CrustaceanSuccessionDesk() {}
	virtual Future<Void> generation() = 0;
	virtual Optional<Future<Void>> replaced() = 0;
	virtual void restart() = 0;
};

class CrustaceanRelayDesk {
public:
	virtual ~CrustaceanRelayDesk() {}
	virtual Future<Void> receive() = 0;
	virtual Future<Void> changed() = 0;
	virtual void passOn() = 0;
};

class CrustaceanEnquiryDesk {
public:
	virtual ~CrustaceanEnquiryDesk() {}
	virtual Optional<Future<Void>> ask() = 0;
	virtual Future<Void> leaderChanged() = 0;
};

enum class CrustaceanAcquaintance : int32_t { Everyone, Same, Renewed };

Future<Void> crustaceanSucceed(CrustaceanSuccessionDesk*);
Future<Void> crustaceanRelay(CrustaceanRelayDesk*);
Future<Void> crustaceanEnquire(CrustaceanEnquiryDesk*);
CrustaceanAcquaintance crustaceanAcquaintance(const std::vector<UID>& proxies,
                                              const std::vector<UID>& known,
                                              size_t most);
std::string crustaceanConnectionText(KeyRef key, const std::vector<std::string>& coordinators);
OpenDatabaseRequest crustaceanSurveyed(const std::map<NetworkAddress, ClientStatusInfo>& clients, size_t most);
