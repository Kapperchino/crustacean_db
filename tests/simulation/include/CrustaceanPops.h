#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanHistory.h"

struct CrustaceanPopLedger;
struct CrustaceanDrain {
	int32_t generation, set, worker, router;
};
extern "C" {
CrustaceanPopLedger* crustacean_pops_create();
void crustacean_pops_destroy(CrustaceanPopLedger*);
void crustacean_pops_request(const CrustaceanPopLedger*,
                             const CrustaceanQuorumHistory*,
                             CrustaceanTag,
                             Version upTo,
                             Version knownCommitted,
                             int8_t region,
                             void* context,
                             void (*start)(void* context, CrustaceanDrain));
uint64_t crustacean_pops_drain(const CrustaceanPopLedger*,
                               CrustaceanUid,
                               void* log,
                               CrustaceanTag,
                               int32_t router,
                               double delay,
                               CrustaceanCompletion);
Version crustacean_pops_share(const CrustaceanPopLedger*,
                              CrustaceanTag,
                              Version upTo,
                              const int8_t* sharing,
                              size_t count);
}

class CrustaceanPops : NonCopyable {
public:
	CrustaceanPops() : ledger(crustacean_pops_create()) {}
	~CrustaceanPops() { crustacean_pops_destroy(ledger); }

	void request(TagPartitionedLogSystem& system, Tag tag, Version upTo, Version knownCommitted, int8_t region) const;
	Version share(Tag tag, Version upTo, std::set<int8_t> const& sharing) const;

private:
	Future<Void> drain(TagPartitionedLogSystem const& system, Tag tag, CrustaceanDrain) const;

	CrustaceanPopLedger* const ledger;
};
