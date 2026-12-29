#include "CrustaceanGranuleFetching.h"
#include "CrustaceanBlobRecord.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "fdbserver/Knobs.h"

using CrustaceanGranuleOutlet = PromiseStream<RangeResult>;

extern "C" {
uint64_t crustacean_granules_fetch(CrustaceanGranuleOutlet*,
                                   CrustaceanBackupTransaction*,
                                   CrustaceanKey location,
                                   CrustaceanSpan range,
                                   int64_t version,
                                   CrustaceanCompletion);

void crustacean_granule_outlet_send(CrustaceanGranuleOutlet* outlet,
                                    CrustaceanBlobItems<KeyValueRef> rows,
                                    const CrustaceanKey* following) {
	RangeResult page;
	for (const KeyValueRef& row : rows) {
		page.push_back_deep(page.arena(), row);
	}
	page.more = following != nullptr;
	if (following) {
		page.readThrough = KeyRef(page.arena(), toRef(*following));
	}
	outlet->send(page);
}
void crustacean_granule_outlet_close(CrustaceanGranuleOutlet* outlet, CrustaceanOutcome outcome) {
	outlet->sendError(toError(outcome));
}
void crustacean_granule_outlet_drop(CrustaceanGranuleOutlet* outlet) {
	delete outlet;
}
void crustacean_transaction_read_at(CrustaceanBackupTransaction* transaction, int64_t version) {
	nativeTransaction(transaction).setVersion(version);
}
}

Future<Void> crustaceanFetchGranules(const PromiseStream<RangeResult>& results,
                                     Transaction* transaction,
                                     const KeyRange& range,
                                     Version version) {
	const bool shared = SERVER_KNOBS->BG_METADATA_SOURCE != "tenant";
	const StringRef location = shared ? StringRef(SERVER_KNOBS->BG_URL) : StringRef();
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_granules_fetch(new CrustaceanGranuleOutlet(results),
		                                 toBackupTransaction(transaction),
		                                 toCrustacean(location),
		                                 toCrustacean(range),
		                                 version,
		                                 completion);
	});
}
