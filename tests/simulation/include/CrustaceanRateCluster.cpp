#include "CrustaceanRateCluster.h"
#include "CrustaceanFlow.h"
#include "CrustaceanTag.h"
#include "CrustaceanTranslated.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbclient/TagThrottle.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanRows {
	void* context;
	void (*visit)(void* context, CrustaceanKey key, CrustaceanKey value);
};

struct CrustaceanImposition {
	CrustaceanRateTag tag;
	double rate, duration, expiration;
	TagThrottledReason cause;
};

extern "C" {

void crustacean_rate_database_drop(Database* database) {
	delete database;
}

ReadYourWritesTransaction* crustacean_rate_ledger_open() {
	return new ReadYourWritesTransaction();
}
void crustacean_rate_ledger_close(ReadYourWritesTransaction* transaction) {
	delete transaction;
}
void crustacean_rate_ledger_restart(ReadYourWritesTransaction* transaction, const Database* database) {
	*transaction = ReadYourWritesTransaction(*database);
}
void crustacean_rate_ledger_prepare(ReadYourWritesTransaction* transaction) {
	transaction->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
	transaction->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
}
CrustaceanOperation* crustacean_rate_ledger_get(ReadYourWritesTransaction* transaction, CrustaceanKey key) {
	return toOperation(transaction->get(toRef(key)));
}
CrustaceanOperation* crustacean_rate_ledger_scan(ReadYourWritesTransaction* transaction,
                                                 CrustaceanKey begin,
                                                 CrustaceanKey end) {
	return toTranslated(transaction->getRange(KeyRangeRef(toRef(begin), toRef(end)), CLIENT_KNOBS->TOO_MANY),
	                    toBox<RangeResult>);
}
CrustaceanOutcome crustacean_rate_ledger_set(ReadYourWritesTransaction* transaction,
                                             CrustaceanKey key,
                                             CrustaceanKey value) {
	return attempted([&] { transaction->set(toRef(key), toRef(value)); });
}
CrustaceanOperation* crustacean_rate_ledger_watch(ReadYourWritesTransaction* transaction, CrustaceanKey key) {
	return toOperation(transaction->watch(toRef(key)));
}
CrustaceanOperation* crustacean_rate_ledger_commit(ReadYourWritesTransaction* transaction) {
	return toOperation(transaction->commit());
}
CrustaceanOperation* crustacean_rate_ledger_recover(ReadYourWritesTransaction* transaction, CrustaceanOutcome outcome) {
	return toOperation(transaction->onError(toError(outcome)));
}

void crustacean_rate_rows_take(RangeResult* rows, CrustaceanRows visitor) {
	for (const auto& row : *rows) {
		visitor.visit(visitor.context, toCrustacean(row.key), toCrustacean(row.value));
	}
	delete rows;
}

uint64_t crustacean_rate_tag_hash(CrustaceanKey tag) {
	return std::hash<TransactionTagRef>{}(toRef(tag));
}

CrustaceanOutcome crustacean_rate_throttle_impose(const Database* database, const CrustaceanImposition* imposition) {
	return attempted([&] {
		TagSet tags;
		tags.addTag(toRef(imposition->tag.text));
		return toOperation(ThrottleApi::throttleTags(Reference<DatabaseContext>::addRef(database->getPtr()),
		                                             tags,
		                                             imposition->rate,
		                                             imposition->duration,
		                                             TagThrottleType::AUTO,
		                                             TransactionPriority::DEFAULT,
		                                             imposition->expiration,
		                                             imposition->cause));
	});
}
void crustacean_rate_throttles_expire(const Database* database) {
	ThrottleApi::expire(database->getReference());
}
}
