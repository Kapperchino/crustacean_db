#include "CrustaceanFailure.h"

struct CrustaceanFailedEndpoint {
	CrustaceanAddress address;
	uint64_t token[2];
};

enum class CrustaceanAvailability : int32_t { Available, Failed };
enum class CrustaceanBreach : int32_t { Missing, Forbidden };

extern "C" {
CrustaceanFailures* crustacean_network_failures(const CrustaceanNetwork*);
void crustacean_network_recently_parted(const CrustaceanNetwork*, CrustaceanCollector<CrustaceanAddress>);
void crustacean_failures_drop(CrustaceanFailures*);
void crustacean_failures_learn(const CrustaceanFailures*, CrustaceanAddress, CrustaceanAvailability);
void crustacean_failures_note_disconnect(const CrustaceanFailures*, CrustaceanAddress);
void crustacean_failures_note_breach(const CrustaceanFailures*, CrustaceanFailedEndpoint, CrustaceanBreach);
CrustaceanAvailability crustacean_failures_of_address(const CrustaceanFailures*, CrustaceanAddress);
CrustaceanAvailability crustacean_failures_of_endpoint(const CrustaceanFailures*, CrustaceanFailedEndpoint);
void crustacean_failures_breaches(const CrustaceanFailures*,
                                  CrustaceanFailedEndpoint,
                                  CrustaceanCollector<CrustaceanBreach>);
uint64_t crustacean_failures_next_change(const CrustaceanFailures*, CrustaceanFailedEndpoint, CrustaceanCompletion);
uint64_t crustacean_failures_until_disconnected(const CrustaceanFailures*,
                                                CrustaceanFailedEndpoint,
                                                CrustaceanCompletion);
uint64_t crustacean_failures_until(const CrustaceanFailures*,
                                   CrustaceanFailedEndpoint,
                                   CrustaceanAvailability,
                                   CrustaceanCompletion);
uint64_t crustacean_failures_until_failed_for(const CrustaceanFailures*,
                                              CrustaceanFailedEndpoint,
                                              double seconds,
                                              double slope,
                                              CrustaceanCompletion);
}

namespace {

CrustaceanFailedEndpoint failedEndpoint(const Endpoint& endpoint) {
	return { toCrustacean(endpoint.getPrimaryAddress()), { endpoint.token.first(), endpoint.token.second() } };
}

CrustaceanAvailability availability(FailureStatus status) {
	return status.isFailed() ? CrustaceanAvailability::Failed : CrustaceanAvailability::Available;
}

FailureStatus failureStatus(CrustaceanAvailability availability) {
	return FailureStatus(availability == CrustaceanAvailability::Failed);
}

Optional<CrustaceanBreach> breachOf(const CrustaceanFailures* failures, const Endpoint& endpoint) {
	Optional<CrustaceanBreach> found;
	crustacean_failures_breaches(
	    failures, failedEndpoint(endpoint), { &found, [](void* found, CrustaceanBreach breach) {
		                                         *static_cast<Optional<CrustaceanBreach>*>(found) = breach;
	                                         } });
	return found;
}

} // namespace

CrustaceanFailureMonitor::CrustaceanFailureMonitor(const CrustaceanNetwork* network)
  : network(network), failures(crustacean_network_failures(network)) {}
CrustaceanFailureMonitor::~CrustaceanFailureMonitor() {
	crustacean_failures_drop(failures);
}
CrustaceanFailureMonitor& CrustaceanFailureMonitor::current() {
	return static_cast<CrustaceanFailureMonitor&>(failureMonitor());
}
FailureStatus CrustaceanFailureMonitor::getState(Endpoint const& endpoint) const {
	return failureStatus(crustacean_failures_of_endpoint(failures, failedEndpoint(endpoint)));
}
FailureStatus CrustaceanFailureMonitor::getState(NetworkAddress const& address) const {
	return failureStatus(crustacean_failures_of_address(failures, toCrustacean(address)));
}
void CrustaceanFailureMonitor::endpointNotFound(Endpoint const& endpoint) {
	crustacean_failures_note_breach(failures, failedEndpoint(endpoint), CrustaceanBreach::Missing);
}
void CrustaceanFailureMonitor::unauthorizedEndpoint(Endpoint const& endpoint) {
	crustacean_failures_note_breach(failures, failedEndpoint(endpoint), CrustaceanBreach::Forbidden);
}
Future<Void> CrustaceanFailureMonitor::onStateChanged(Endpoint const& endpoint) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_failures_next_change(failures, failedEndpoint(endpoint), completion);
	});
}
Future<Void> CrustaceanFailureMonitor::onDisconnectOrFailure(Endpoint const& endpoint) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_failures_until_disconnected(failures, failedEndpoint(endpoint), completion);
	});
}
Future<Void> CrustaceanFailureMonitor::onDisconnect(NetworkAddress const&) {
	throw internal_error();
}
bool CrustaceanFailureMonitor::onlyEndpointFailed(Endpoint const& endpoint) const {
	return permanentlyFailed(endpoint);
}
bool CrustaceanFailureMonitor::permanentlyFailed(Endpoint const& endpoint) const {
	return breachOf(failures, endpoint).present();
}
bool CrustaceanFailureMonitor::knownUnauthorized(Endpoint const& endpoint) const {
	return breachOf(failures, endpoint) == CrustaceanBreach::Forbidden;
}
void CrustaceanFailureMonitor::notifyDisconnect(NetworkAddress const& address) {
	crustacean_failures_note_disconnect(failures, toCrustacean(address));
}
void CrustaceanFailureMonitor::setStatus(NetworkAddress const& address, FailureStatus const& status) {
	crustacean_failures_learn(failures, toCrustacean(address), availability(status));
}
Future<Void> CrustaceanFailureMonitor::until(Endpoint const& endpoint, FailureStatus status) const {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_failures_until(failures, failedEndpoint(endpoint), availability(status), completion);
	});
}
Future<Void> CrustaceanFailureMonitor::untilFailedFor(Endpoint const& endpoint, double seconds, double slope) const {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_failures_until_failed_for(failures, failedEndpoint(endpoint), seconds, slope, completion);
	});
}
std::vector<NetworkAddress> CrustaceanFailureMonitor::recentlyParted() const {
	std::vector<NetworkAddress> parted;
	crustacean_network_recently_parted(network, { &parted, [](void* parted, CrustaceanAddress address) {
		                                             static_cast<std::vector<NetworkAddress>*>(parted)->push_back(
		                                                 crustaceanWorkerAddress(address));
	                                             } });
	return parted;
}

Future<Void> IFailureMonitor::onStateEqual(Endpoint const& endpoint, FailureStatus status) {
	return status == getState(endpoint) ? Future<Void>(Void())
	                                    : CrustaceanFailureMonitor::current().until(endpoint, status);
}
Future<Void> IFailureMonitor::onFailedFor(Endpoint const& endpoint, double seconds, double slope) {
	ASSERT(slope < 1.0);
	return CrustaceanFailureMonitor::current().untilFailedFor(endpoint, seconds, slope);
}
