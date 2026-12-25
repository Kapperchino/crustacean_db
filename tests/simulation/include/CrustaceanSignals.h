#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

struct CrustaceanMarkHandle;
struct CrustaceanSignalHandle;
extern "C" {
void crustacean_mark_release(const CrustaceanMarkHandle*);
int64_t crustacean_mark_get(const CrustaceanMarkHandle*);
void crustacean_mark_set(const CrustaceanMarkHandle*, int64_t version);
uint64_t crustacean_mark_reach(const CrustaceanMarkHandle*, int64_t version, CrustaceanCompletion);
CrustaceanSignalHandle* crustacean_signal_clone(const CrustaceanSignalHandle*);
void crustacean_signal_drop(CrustaceanSignalHandle*);
int32_t crustacean_signal_is_set(const CrustaceanSignalHandle*);
void crustacean_signal_send(const CrustaceanSignalHandle*);
void crustacean_signal_fail(const CrustaceanSignalHandle*, int32_t code);
uint64_t crustacean_signal_await(const CrustaceanSignalHandle*, CrustaceanCompletion);
}

class CrustaceanMark : NonCopyable {
public:
	explicit CrustaceanMark(const CrustaceanMarkHandle* handle) : handle(handle) {}
	~CrustaceanMark() { crustacean_mark_release(handle); }

	Version get() const { return crustacean_mark_get(handle); }
	void set(Version version) { crustacean_mark_set(handle, version); }
	Future<Void> whenAtLeast(Version version) const {
		if (get() >= version) {
			return Void();
		}
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_mark_reach(handle, version, completion); });
	}

private:
	const CrustaceanMarkHandle* const handle;
};

class CrustaceanSignal {
public:
	explicit CrustaceanSignal(const CrustaceanSignalHandle* handle) : handle(crustacean_signal_clone(handle)) {}
	CrustaceanSignal(const CrustaceanSignal& other) : CrustaceanSignal(other.handle) {}
	CrustaceanSignal& operator=(const CrustaceanSignal& other) {
		crustacean_signal_drop(std::exchange(handle, crustacean_signal_clone(other.handle)));
		return *this;
	}
	~CrustaceanSignal() { crustacean_signal_drop(handle); }

	bool isSet() const { return crustacean_signal_is_set(handle); }
	bool canBeSet() const { return !isSet(); }
	void send(Void) const { crustacean_signal_send(handle); }
	void sendError(const Error& error) const { crustacean_signal_fail(handle, error.code()); }
	Future<Void> getFuture() const {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_signal_await(handle, completion); });
	}

private:
	CrustaceanSignalHandle* handle;
};
