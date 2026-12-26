#include "fdbclient/DatabaseContext.h"
#include "CrustaceanCommitProxy.h"
#include "CrustaceanFlow.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbclient/Knobs.h"
#include "fdbserver/ProxyCommitData.actor.h"

struct CrustaceanRestorationKnobs {
	int64_t lockBytes, batchBytes, mostReadBytes, leastReadBytes, versionsPerBlock, versionsPerHash;
	double decay, growth;
};
enum class CrustaceanSealing : int32_t { Untracked, Open, Sealed };
struct CrustaceanRestored {
	MutationRef change, sealed;
	CrustaceanSealing sealing;
};
struct CrustaceanRestorationCommit {
	const CrustaceanRestored* first;
	size_t count;
	const CrustaceanSpan* conflicts;
	size_t conflictCount;
	int64_t snapshot;
};

template <class Header>
static Future<Value> unsealed(ProxyCommitData* proxy, const MutationRef& sealed, const Header& header) {
	return map(GetEncryptCipherKeys<ClientDBInfo>::getEncryptCipherKeys(
	               proxy->cx->clientInfo, header, BlobCipherMetrics::RESTORE),
	           [sealed = Standalone<MutationRef>(sealed)](const TextAndHeaderCipherKeys& keys) {
		           Arena arena;
		           StringRef opened;
		           sealed.decrypt(keys, arena, BlobCipherMetrics::RESTORE, &opened);
		           return Value(opened, arena);
	           });
}

extern "C" {
CrustaceanRestorationKnobs crustacean_restorations_knobs() {
	return { CLIENT_KNOBS->BACKUP_LOCK_BYTES,       CLIENT_KNOBS->BACKUP_LOG_WRITE_BATCH_MAX_SIZE,
		     CLIENT_KNOBS->APPLY_MAX_LOCK_BYTES,    CLIENT_KNOBS->APPLY_MIN_LOCK_BYTES,
		     CLIENT_KNOBS->APPLY_BLOCK_SIZE,        CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		     CLIENT_KNOBS->APPLY_MAX_DECAY_RATE,    CLIENT_KNOBS->APPLY_MAX_INCREASE_FACTOR };
}
DatabaseContext* crustacean_restorations_database(ProxyCommitData* proxy) {
	return proxy->cx.getPtr();
}
int32_t crustacean_restorations_provisional(ProxyCommitData* proxy) {
	return proxy->provisional;
}
int64_t crustacean_restorations_committed(ProxyCommitData* proxy) {
	return proxy->committedVersion.get();
}
int32_t crustacean_restorations_tenant(ProxyCommitData* proxy, int64_t id) {
	return proxy->tenantMap.count(id);
}
CrustaceanOutcome crustacean_restorations_domain(const MutationRef* sealed) {
	return attempted([&] { return sealed->encryptDomainId(); });
}
CrustaceanOperation* crustacean_restorations_unseal(ProxyCommitData* proxy, const MutationRef* sealed) {
	return toOperation(guarded([&] {
		return CLIENT_KNOBS->ENABLE_CONFIGURABLE_ENCRYPTION
		           ? unsealed(proxy, *sealed, sealed->configurableEncryptionHeader())
		           : unsealed(proxy, *sealed, *sealed->encryptionHeader());
	}));
}
CommitTransactionRequest* crustacean_restorations_draft() {
	return new CommitTransactionRequest();
}
void crustacean_restorations_discard(CommitTransactionRequest* draft) {
	delete draft;
}
CrustaceanOperation* crustacean_restorations_commit(ProxyCommitData* proxy,
                                                    CommitTransactionRequest* draft,
                                                    CrustaceanRestorationCommit commit) {
	return toOperation(guarded([&] {
		CommitTransactionRequest& request = *draft;
		CommitTransactionRef& transaction = request.transaction;
		std::for_each_n(commit.first, commit.count, [&](const CrustaceanRestored& restored) {
			transaction.mutations.push_back_deep(request.arena, restored.change);
			if (restored.sealing != CrustaceanSealing::Untracked) {
				transaction.encryptedMutations.push_back_deep(request.arena,
				                                              restored.sealing == CrustaceanSealing::Sealed
				                                                  ? Optional<MutationRef>(restored.sealed)
				                                                  : Optional<MutationRef>());
			}
		});
		std::for_each_n(commit.conflicts, commit.conflictCount, [&](const CrustaceanSpan& conflict) {
			transaction.write_conflict_ranges.push_back_deep(request.arena, toRef(conflict));
		});
		transaction.read_snapshot = commit.snapshot;
		request.flags = request.flags | CommitTransactionRequest::FLAG_IS_LOCK_AWARE;
		return success(proxy->commit.getReply(request));
	}));
}
}
