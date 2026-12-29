#pragma once
#include "CrustaceanRestore.h"

struct CrustaceanDelivered {
	CrustaceanDated dated;
	int64_t bytes;
};

struct CrustaceanShipment {
	CrustaceanRestoreAsset asset;
	int64_t index;
	const CrustaceanDelivered* changes;
	size_t count;
	int32_t batch, isRangeFile;
};

struct CrustaceanApplierKnobs {
	CrustaceanRoleKnobs role;
	double transactionBytes = SERVER_KNOBS->FASTRESTORE_TXN_BATCH_MAX_BYTES;
	double transactionClears = SERVER_KNOBS->FASTRESTORE_TXN_CLEAR_MAX;
	int64_t transactionRetries = SERVER_KNOBS->FASTRESTORE_TXN_RETRY_MAX;
	double transactionDelaySeconds = SERVER_KNOBS->FASTRESTORE_TXN_EXTRA_DELAY;
	int64_t fetchedKeys = SERVER_KNOBS->FASTRESTORE_APPLIER_FETCH_KEYS_SIZE;
	double initialWriteMegabytes = SERVER_KNOBS->FASTRESTORE_WRITE_BW_MB / SERVER_KNOBS->FASTRESTORE_NUM_APPLIERS;
	int64_t atomicWeight = CLIENT_KNOBS->FASTRESTORE_ATOMICOP_WEIGHT;
	int64_t tracedRequests = SERVER_KNOBS->FASTRESTORE_NUM_TRACE_EVENTS;
	int64_t longestValue = CLIENT_KNOBS->VALUE_SIZE_LIMIT;
	int32_t skipsDatabase = SERVER_KNOBS->FASTRESTORE_NOT_WRITE_DB;
};

enum class CrustaceanApplierTopic : int32_t { Heartbeat, Ship, Write, Rate, Initialize, Finish };

struct CrustaceanApplierPage {
	CrustaceanApplierTopic topic;
	int32_t batch, terminates;
	double megabytes;
	CrustaceanReply reply;
	CrustaceanShipment shipment;
};

class CrustaceanApplierLetter : NonCopyable {
public:
	using Request = std::variant<RestoreSimpleRequest,
	                             RestoreSendVersionedMutationsRequest,
	                             RestoreVersionBatchRequest,
	                             RestoreUpdateRateRequest,
	                             RestoreFinishRequest>;

	CrustaceanApplierLetter(size_t place, Request request)
	  : topic(CrustaceanApplierTopic(place)), request(std::move(request)) {}

	CrustaceanApplierPage open(UID applier);

private:
	const CrustaceanApplierTopic topic;
	const Request request;
	std::vector<CrustaceanDelivered> changes;
};
