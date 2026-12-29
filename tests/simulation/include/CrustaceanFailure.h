#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanWorkerAddress.h"
#include "fdbrpc/FailureMonitor.h"

struct CrustaceanFailures;
struct CrustaceanNetwork;

class CrustaceanFailureMonitor final : public IFailureMonitor {
public:
	explicit CrustaceanFailureMonitor(const CrustaceanNetwork*);
	~CrustaceanFailureMonitor();

	static CrustaceanFailureMonitor& current();

	FailureStatus getState(Endpoint const&) const override;
	FailureStatus getState(NetworkAddress const&) const override;
	void endpointNotFound(Endpoint const&) override;
	void unauthorizedEndpoint(Endpoint const&) override;
	Future<Void> onStateChanged(Endpoint const&) override;
	Future<Void> onDisconnectOrFailure(Endpoint const&) override;
	Future<Void> onDisconnect(NetworkAddress const&) override;
	bool onlyEndpointFailed(Endpoint const&) const override;
	bool permanentlyFailed(Endpoint const&) const override;
	bool knownUnauthorized(Endpoint const&) const override;
	void notifyDisconnect(NetworkAddress const&) override;
	void setStatus(NetworkAddress const&, FailureStatus const&) override;

	Future<Void> until(Endpoint const&, FailureStatus) const;
	Future<Void> untilFailedFor(Endpoint const&, double seconds, double slope) const;
	std::vector<NetworkAddress> recentlyParted() const;

private:
	const CrustaceanNetwork* network;
	CrustaceanFailures* failures;
};
