#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanClientWatchTicket {
public:
	virtual ~CrustaceanClientWatchTicket() {}
	virtual Future<Version> listen() = 0;
	virtual CrustaceanBackupTransaction* compare() = 0;
	virtual int64_t comparedTenant() const = 0;
};

struct CrustaceanClientWatchPages;

class CrustaceanClientWatches : NonCopyable {
public:
	CrustaceanClientWatches();
	~CrustaceanClientWatches();

	size_t size() const;
	void forget(int64_t tenantId, KeyRef key);
	Future<Void> watch(CrustaceanClientWatchTicket*,
	                   int64_t tenantId,
	                   KeyRef key,
	                   const Optional<Value>& value,
	                   Version version);

private:
	CrustaceanClientWatchPages* const pages;
};
