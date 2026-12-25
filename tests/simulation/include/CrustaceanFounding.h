#pragma once
#include "CrustaceanMuster.h"

struct CrustaceanMandate {
	int32_t forced;
	int8_t safe;
};

CrustaceanMandate crustaceanMandate(const ClusterRecoveryData&);

CommitTransactionRequest crustaceanFound(ClusterRecoveryData&,
                                         const std::vector<StorageServerInterface>& seedServers,
                                         const CrustaceanTransactions& changes);

void crustaceanForceRegions(ClusterRecoveryData&, CrustaceanTransactions& changes);
