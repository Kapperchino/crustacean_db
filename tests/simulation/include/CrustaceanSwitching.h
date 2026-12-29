#pragma once
#include "CrustaceanFlow.h"

enum class CrustaceanProtocolChange : int32_t { Ignore, Refresh, Disconnect, Connect, ConnectWhenReady };
enum class CrustaceanClusterNaming : int32_t { ByConnection, ByCluster };
enum class CrustaceanHeldState : int32_t { Nothing, OwnVersion, OtherVersion };

struct CrustaceanProtocolSituation {
	int32_t initialization, isKnown;
	uint64_t known, next;
	int32_t hasClient, isLoaded, opensAtOnce;
};

extern "C" CrustaceanProtocolChange crustacean_protocol_change(CrustaceanProtocolSituation);

class CrustaceanSharedStateDesk {
public:
	virtual ~CrustaceanSharedStateDesk() {}
	virtual CrustaceanClusterNaming naming() = 0;
	virtual Future<Void> readName() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual CrustaceanHeldState held() = 0;
	virtual void create() = 0;
	virtual void refuse() = 0;
	virtual Future<Void> join() = 0;
};

Future<Void> crustaceanShareState(CrustaceanSharedStateDesk*);
