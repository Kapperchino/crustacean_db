#include "CrustaceanRegent.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

namespace {

enum Whereabouts : int32_t { Shards, Granules };

template <class Interface>
void enthrone(std::vector<Interface>& proxies) {
	proxies = std::vector<Interface>(1);
	proxies[0].provisional = true;
	proxies[0].initEndpoints();
}

uint64_t isTentative(const GetReadVersionRequest& request) {
	const uint32_t needed =
	    GetReadVersionRequest::FLAG_CAUSAL_READ_RISKY | GetReadVersionRequest::FLAG_USE_PROVISIONAL_PROXIES;
	return (request.flags & needed) == needed;
}

#ifdef CRUSTACEAN_SHADOW
bool isDeclaration(ClusterRecoveryData& recovery, const CommitTransactionRef& petition) {
	const auto& reads = petition.read_conflict_ranges;
	return petition.read_snapshot == recovery.lastEpochEnd &&
	       std::none_of(
	           reads.begin(), reads.end(), [](const KeyRangeRef& read) { return read.contains(lastEpochEndKey); }) &&
	       std::any_of(petition.mutations.begin(), petition.mutations.end(), [&](const MutationRef& mutation) {
		       return recovery.configuration.involveMutation(mutation);
	       });
}
#endif

} // namespace

void CrustaceanRegency::ascend() {
	declared = Standalone<CommitTransactionRef>();
	enthrone(recovery->provisionalCommitProxies);
	enthrone(recovery->provisionalGrvProxies);
	const Future<Void> commitProxy = waitFailureServer(recovery->provisionalCommitProxies[0].waitFailure.getFuture());
	const Future<Void> grvProxy = waitFailureServer(recovery->provisionalGrvProxies[0].waitFailure.getFuture());
	failure = commitProxy || grvProxy;
	recovery->registrationTrigger.trigger();
	const Optional<Value> lock = recovery->txnStateStore->readValue(databaseLockedKey).get();
	locked = lock.present() && lock.get().size();
	metadataVersion = recovery->txnStateStore->readValue(metadataVersionKey).get();
}

CrustaceanOperation* CrustaceanRegency::versionRequest() {
	reading = GetReadVersionRequest();
	return new CrustaceanIncoming<GetReadVersionRequest>(
	    recovery->provisionalGrvProxies[0].getConsistentReadVersion.getFuture(), reading, isTentative);
}

void CrustaceanRegency::answer(bool granted) const {
	if (granted) {
		GetReadVersionReply reply;
		reply.version = recovery->lastEpochEnd;
		reply.locked = locked;
		reply.metadataVersion = metadataVersion;
		reply.proxyId = recovery->provisionalGrvProxies[0].id();
		reading.reply.send(reply);
	} else {
		reading.reply.send(Never());
	}
}

CrustaceanOperation* CrustaceanRegency::commitRequest() {
#ifdef CRUSTACEAN_SHADOW
	ASSERT(!isDeclaration(*recovery, petition.transaction) || declared.mutations.size());
#endif
	petition = CommitTransactionRequest();
	return new CrustaceanIncoming<CommitTransactionRequest>(
	    recovery->provisionalCommitProxies[0].commit.getFuture(), petition);
}

const CommitTransactionRef& CrustaceanRegency::receive() const {
	petition.reply.send(Never());
	return petition.transaction;
}

bool CrustaceanRegency::involves(size_t index) const {
	const MutationRef& mutation = petition.transaction.mutations[index];
	TraceEvent("PM_CTM", recovery->dbgid)
	    .detail("MType", mutation.type)
	    .detail("Param1", mutation.param1)
	    .detail("Param2", mutation.param2);
	return recovery->configuration.involveMutation(mutation);
}

void CrustaceanRegency::declare() const {
	const CommitTransactionRef& transaction = petition.transaction;
#ifdef CRUSTACEAN_SHADOW
	ASSERT(isDeclaration(*recovery, transaction));
#endif
	declared = Standalone<CommitTransactionRef>();
	declared.read_snapshot = invalidVersion;
	declared.mutations.append_deep(
	    declared.arena(), transaction.mutations.begin(), transaction.mutations.size());
	declared.write_conflict_ranges.append_deep(
	    declared.arena(), transaction.write_conflict_ranges.begin(), transaction.write_conflict_ranges.size());
}

CrustaceanOperation* CrustaceanRegency::locationRequest(int32_t whereabouts) {
	const CommitProxyInterface& proxy = recovery->provisionalCommitProxies[0];
	if (whereabouts == Shards) {
		shards = GetKeyServerLocationsRequest();
		return new CrustaceanIncoming<GetKeyServerLocationsRequest>(proxy.getKeyServersLocations.getFuture(), shards);
	}
	granules = GetBlobGranuleLocationsRequest();
	return new CrustaceanIncoming<GetBlobGranuleLocationsRequest>(proxy.getBlobGranuleLocations.getFuture(), granules);
}

void CrustaceanRegency::ignoreLocation(int32_t whereabouts) const {
	if (whereabouts == Shards) {
		shards.reply.send(Never());
	} else {
		granules.reply.send(Never());
	}
}

extern "C" {
void crustacean_throne_drop(CrustaceanRegency* throne) {
	delete throne;
}
CrustaceanOperation* crustacean_throne_activation(CrustaceanRegency* throne) {
	return toOperation(throne->activation);
}
CrustaceanOutcome crustacean_throne_ascend(CrustaceanRegency* throne) {
	return attempted([&] { throne->ascend(); });
}
CrustaceanOperation* crustacean_throne_version_request(CrustaceanRegency* throne) {
	return throne->versionRequest();
}
int64_t crustacean_throne_epoch_end(CrustaceanRegency* throne) {
	return throne->epochEnd();
}
void crustacean_throne_answer(CrustaceanRegency* throne, int32_t granted) {
	throne->answer(granted);
}
CrustaceanOperation* crustacean_throne_commit_request(CrustaceanRegency* throne) {
	return throne->commitRequest();
}
int64_t crustacean_throne_receive(CrustaceanRegency* throne, CrustaceanCollector<CrustaceanSpan> reads) {
	const CommitTransactionRef& transaction = throne->receive();
	for (const auto& read : transaction.read_conflict_ranges) {
		reads({ toCrustacean(read.begin), toCrustacean(read.end) });
	}
	return transaction.read_snapshot;
}
size_t crustacean_throne_mutations(CrustaceanRegency* throne) {
	return throne->mutations();
}
int32_t crustacean_throne_involves(CrustaceanRegency* throne, size_t mutation) {
	return throne->involves(mutation);
}
void crustacean_throne_declare(CrustaceanRegency* throne) {
	throne->declare();
}
CrustaceanOperation* crustacean_throne_location_request(CrustaceanRegency* throne, int32_t whereabouts) {
	return throne->locationRequest(whereabouts);
}
void crustacean_throne_ignore_location(CrustaceanRegency* throne, int32_t whereabouts) {
	throne->ignoreLocation(whereabouts);
}
CrustaceanOperation* crustacean_throne_failure(CrustaceanRegency* throne) {
	return toOperation(throne->failure);
}
}
