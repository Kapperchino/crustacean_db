#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"

enum class CrustaceanNomination : int32_t { Unchanged, Changed, Forwarded };
enum class CrustaceanElection : int32_t { Undecided, Forwarded, Elected };
enum class CrustaceanStaleness : int32_t { Recent, Lasting };
enum class CrustaceanRegistrationReply : int32_t { Forwarded, Informed, Failed };

class CrustaceanElectorateDesk {
public:
	virtual ~CrustaceanElectorateDesk() {}
	virtual size_t coordinators() = 0;
	virtual Future<Void> ask(size_t coordinator) = 0;
	virtual CrustaceanNomination adopt(size_t coordinator) = 0;
	virtual Optional<Future<Void>> companion() = 0;
	virtual CrustaceanElection judge() = 0;
	virtual Optional<Future<Void>> keepConnection() = 0;
	virtual void proclaim() = 0;
};

class CrustaceanFollowerDesk {
public:
	virtual ~CrustaceanFollowerDesk() {}
	virtual bool isLed() = 0;
	virtual Future<Void> leaderChanged() = 0;
	virtual void renewRequest() = 0;
	virtual void reuseRequest() = 0;
	virtual Future<Void> ask() = 0;
	virtual void adopt() = 0;
};

class CrustaceanRegistrantDesk {
public:
	virtual ~CrustaceanRegistrantDesk() {}
	virtual size_t coordinators() = 0;
	virtual void prepare(size_t coordinator) = 0;
	virtual Optional<Future<bool>> compareFile() = 0;
	virtual size_t storedCoordinators() = 0;
	virtual Future<Void> adoptFile() = 0;
	virtual void reportStaleFile(CrustaceanStaleness) = 0;
	virtual Future<Void> ask() = 0;
	virtual CrustaceanRegistrationReply hear() = 0;
	virtual Optional<Future<Void>> keepConnection() = 0;
	virtual void proclaim() = 0;
};

Future<Void> crustaceanWatchElection(CrustaceanElectorateDesk*);
Future<Void> crustaceanFollowLeader(CrustaceanFollowerDesk*, double longestAge);
Future<Void> crustaceanRegister(CrustaceanRegistrantDesk*, double reconnectionDelay);
