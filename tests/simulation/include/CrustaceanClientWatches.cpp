#include "CrustaceanClientWatches.h"

struct CrustaceanClientWatch {
	int64_t tenant;
	CrustaceanKey key;
	const CrustaceanKey* value;
	int64_t version;
};

extern "C" {
CrustaceanClientWatchPages* crustacean_client_watches_new();
void crustacean_client_watches_drop(CrustaceanClientWatchPages*);
size_t crustacean_client_watches_size(const CrustaceanClientWatchPages*);
void crustacean_client_watches_forget(const CrustaceanClientWatchPages*, int64_t tenant, CrustaceanKey key);
uint64_t crustacean_client_watches_watch(const CrustaceanClientWatchPages*,
                                     CrustaceanClientWatchTicket*,
                                     CrustaceanClientWatch,
                                     CrustaceanCompletion);

void crustacean_client_watch_ticket_drop(CrustaceanClientWatchTicket* ticket) {
	delete ticket;
}
CrustaceanOperation* crustacean_client_watch_ticket_listen(CrustaceanClientWatchTicket* ticket) {
	return toOperation(guarded([&] { return ticket->listen(); }));
}
CrustaceanBackupTransaction* crustacean_client_watch_ticket_compare(CrustaceanClientWatchTicket* ticket) {
	return ticket->compare();
}
int64_t crustacean_client_watch_ticket_tenant(const CrustaceanClientWatchTicket* ticket) {
	return ticket->comparedTenant();
}
}

CrustaceanClientWatches::CrustaceanClientWatches() : pages(crustacean_client_watches_new()) {}

CrustaceanClientWatches::~CrustaceanClientWatches() {
	crustacean_client_watches_drop(pages);
}

size_t CrustaceanClientWatches::size() const {
	return crustacean_client_watches_size(pages);
}

void CrustaceanClientWatches::forget(int64_t tenantId, KeyRef key) {
	crustacean_client_watches_forget(pages, tenantId, toCrustacean(key));
}

Future<Void> CrustaceanClientWatches::watch(CrustaceanClientWatchTicket* ticket,
                                        int64_t tenantId,
                                        KeyRef key,
                                        const Optional<Value>& value,
                                        Version version) {
	const CrustaceanKey text = toCrustacean(value.orDefault(Value()));
	const CrustaceanClientWatch watch{ tenantId, toCrustacean(key), value.present() ? &text : nullptr, version };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_client_watches_watch(pages, ticket, watch, completion);
	});
}
