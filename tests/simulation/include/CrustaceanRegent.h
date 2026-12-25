#pragma once
#include "CrustaceanMuster.h"

class CrustaceanRegency : NonCopyable {
public:
	CrustaceanRegency(Reference<ClusterRecoveryData> recovery,
	                 Future<Void> activation,
	                 Standalone<CommitTransactionRef>& declared)
	  : activation(activation), recovery(recovery), declared(declared) {}

	void ascend();
	CrustaceanOperation* versionRequest();
	Version epochEnd() const { return recovery->lastEpochEnd; }
	void answer(bool granted) const;
	CrustaceanOperation* commitRequest();
	const CommitTransactionRef& receive() const;
	size_t mutations() const { return petition.get().transaction.mutations.size(); }
	bool involves(size_t mutation) const;
	void declare() const;
	CrustaceanOperation* locationRequest(int32_t whereabouts);
	void ignoreLocation(int32_t whereabouts) const;

	const Future<Void> activation;
	Future<Void> failure = Never();

private:
	const Reference<ClusterRecoveryData> recovery;
	Standalone<CommitTransactionRef>& declared;
	bool locked = false;
	Optional<Value> metadataVersion;
	Optional<GetReadVersionRequest> reading;
	Optional<CommitTransactionRequest> petition;
	Optional<GetKeyServerLocationsRequest> shards;
	Optional<GetBlobGranuleLocationsRequest> granules;
};
