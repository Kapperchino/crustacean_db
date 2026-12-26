#pragma once
#include "fdbclient/ConfigTransactionInterface.h"
#include "fdbclient/DatabaseContext.h"

struct CrustaceanConfiguring;

class CrustaceanConfigTransaction : NonCopyable {
public:
	~CrustaceanConfigTransaction();
	Future<Version> getReadVersion();
	Optional<Version> getCachedReadVersion() const;
	Future<Optional<Value>> get(KeyRef key);
	Future<RangeResult> getRange(KeyRangeRef keys);
	void set(KeyRef key, ValueRef value);
	void clear(KeyRef key);
	Future<Void> commit();
	Version getCommittedVersion() const;
	int64_t getApproximateSize() const;
	Future<Void> onError(const Error&);
	void reset();
	void fullReset();
	void debugTransaction(UID);
	void checkDeferredError(const Error&) const;

protected:
	CrustaceanConfigTransaction(const Database& cx, CrustaceanConfiguring* transaction)
	  : cx(cx), transaction(transaction) {}

private:
	Database cx;
	CrustaceanConfiguring* transaction;
};

class PaxosConfigTransactionImpl : public CrustaceanConfigTransaction {
public:
	explicit PaxosConfigTransactionImpl(const Database&);
	explicit PaxosConfigTransactionImpl(const std::vector<ConfigTransactionInterface>&);
};

class SimpleConfigTransactionImpl : public CrustaceanConfigTransaction {
public:
	explicit SimpleConfigTransactionImpl(const Database&);
	explicit SimpleConfigTransactionImpl(const ConfigTransactionInterface&);
};
