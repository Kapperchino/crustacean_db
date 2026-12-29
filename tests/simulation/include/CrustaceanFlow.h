#pragma once
#include "CrustaceanBytes.h"
#include "flow/flow.h"
#include <bit>

struct CrustaceanWaker;

enum class CrustaceanState : uint32_t { Pending, Ready, Failed, Never };

struct CrustaceanOutcome {
	uint64_t value;
	CrustaceanState state;
	uint16_t code;
	uint16_t injected;
};

struct CrustaceanCompletion {
	void* actor;
	uint8_t* (*allocate)(void* actor, size_t length);
	void (*finish)(void* actor, CrustaceanOutcome);
};

extern "C" {
void crustacean_waker_wake(CrustaceanWaker*);
void crustacean_waker_drop(CrustaceanWaker*);
void crustacean_loan_return(void*);
void crustacean_task_cancel(uint64_t);
}

class CrustaceanOperation {
public:
	virtual ~CrustaceanOperation() {}
	virtual CrustaceanOutcome outcome() = 0;
	virtual void listen(CrustaceanWaker*) = 0;
	virtual void rest() {}
};

inline uint64_t encode(const Void&) {
	return 0;
}
inline uint64_t encode(const int& number) {
	return number;
}
inline uint64_t encode(const int64_t& number) {
	return number;
}
inline uint64_t encode(const uint32_t& number) {
	return number;
}
inline uint64_t encode(const double& number) {
	return std::bit_cast<uint64_t>(number);
}
inline uint64_t encode(const Standalone<StringRef>& text) {
	return reinterpret_cast<uint64_t>(new Standalone<StringRef>(text));
}
inline uint64_t encode(const Optional<Standalone<StringRef>>& text) {
	return text.present() ? encode(text.get()) : 0;
}
uint64_t encode(const Reference<class IAsyncFile>&);

inline CrustaceanOutcome failed(const Error& error) {
	return { 0, CrustaceanState::Failed, uint16_t(error.code()), uint16_t(error.isInjectedFault()) };
}

inline Error toError(const CrustaceanOutcome& outcome) {
	Error error = Error::fromCode(outcome.code);
	return outcome.injected ? error.asInjectedFault() : error;
}

inline void demand(const CrustaceanOutcome& outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		throw toError(outcome);
	}
}

template <class Attempt>
CrustaceanOutcome attempted(Attempt attempt) {
	using Result = decltype(attempt());
	static_assert(std::is_pointer_v<Result> || std::is_integral_v<Result> || std::is_void_v<Result>);
	try {
		if constexpr (std::is_pointer_v<Result>) {
			return { reinterpret_cast<uint64_t>(attempt()), CrustaceanState::Ready, 0, 0 };
		} else if constexpr (std::is_integral_v<Result>) {
			return { uint64_t(attempt()), CrustaceanState::Ready, 0, 0 };
		} else {
			attempt();
			return { 0, CrustaceanState::Ready, 0, 0 };
		}
	} catch (Error& error) {
		return failed(error);
	} catch (...) {
		return failed(unknown_error());
	}
}

template <class Start>
auto guarded(Start start) -> decltype(start()) {
	try {
		return start();
	} catch (Error& error) {
		return error;
	} catch (...) {
		return unknown_error();
	}
}

template <class T>
class CrustaceanAwaited final : public CrustaceanOperation, public Callback<T> {
public:
	explicit CrustaceanAwaited(Future<T> future) : future(future) {}
	~CrustaceanAwaited() override {
		if (waker) {
			Callback<T>::remove();
			crustacean_waker_drop(waker);
		}
	}

	CrustaceanOutcome outcome() override {
		if (!future.isReady()) {
			return { 0, CrustaceanState::Pending, 0, 0 };
		}
		if (future.isError()) {
			return failed(future.getError());
		}
		return { encode(future.get()), CrustaceanState::Ready, 0, 0 };
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			Future<T>(future).addCallbackAndClear(this);
		}
	}

	void fire(const T&) override { wake(); }
	void fire(T&&) override { wake(); }
	void error(Error) override { wake(); }

private:
	void wake() {
		Callback<T>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	Future<T> future;
	CrustaceanWaker* waker = nullptr;
};

template <class T>
CrustaceanOperation* awaited(Future<T> future) {
	return new CrustaceanAwaited<T>(future);
}

struct CrustaceanEvent {
	const char* kind;
	uint64_t id[2];
	int32_t severity;
	double quietSeconds;
	CrustaceanOutcome fault;
	size_t preceding;
	const struct CrustaceanDetail* details;
	size_t count;
	int32_t longest;
	int32_t longestDetail;
	CrustaceanKey topic;
};
extern "C" void crustacean_describe(TraceEvent*, const CrustaceanEvent*);

template <class T>
CrustaceanOperation* toOperation(Future<T> future) {
	return awaited(future);
}

struct CrustaceanAsked {
	virtual ~CrustaceanAsked() {}
};
template <class Request>
struct CrustaceanAskedOf final : CrustaceanAsked {
	explicit CrustaceanAskedOf(const Request& request) : request(request) {}
	const Request request;
};

class IAsyncFile;
CrustaceanOperation* crustaceanOpened(Future<Reference<IAsyncFile>>);

template <class T>
struct CrustaceanDecoded {
	static T decode(uint64_t value) { return T(value); }
};
template <class T>
struct CrustaceanDecoded<Reference<T>> {
	static Reference<T> decode(uint64_t value) { return Reference<T>(reinterpret_cast<T*>(value)); }
};

template <class T, class Decoder = CrustaceanDecoded<T>>
class CrustaceanActor final : public SAV<T>, public FastAllocated<CrustaceanActor<T, Decoder>> {
public:
	using FastAllocated<CrustaceanActor<T, Decoder>>::operator new;
	using FastAllocated<CrustaceanActor<T, Decoder>>::operator delete;

	template <class Start>
	static Future<T> run(Start start) {
		auto actor = new CrustaceanActor();
		actor->task = start(CrustaceanCompletion{ actor, allocate, finish });
		return Future<T>(actor);
	}

	void cancel() override { crustacean_task_cancel(task); }
	void destroy() override { delete this; }

private:
	CrustaceanActor() : SAV<T>(1, 1) {}

	static uint8_t* allocate(void* actor, size_t length) {
		if constexpr (std::is_same_v<T, Standalone<StringRef>>) {
			auto& contents = static_cast<CrustaceanActor*>(actor)->contents;
			contents = makeString(length);
			return mutateString(contents);
		}
		return nullptr;
	}

	static void finish(void* self, CrustaceanOutcome outcome) {
		auto actor = static_cast<CrustaceanActor*>(self);
		if (outcome.state == CrustaceanState::Failed) {
			actor->sendErrorAndDelPromiseRef(toError(outcome));
		} else if constexpr (std::is_same_v<T, Standalone<StringRef>>) {
			actor->sendAndDelPromiseRef(std::move(actor->contents));
		} else if constexpr (std::is_same_v<T, Void>) {
			actor->sendAndDelPromiseRef(Void());
		} else {
			actor->sendAndDelPromiseRef(Decoder::decode(outcome.value));
		}
	}

	uint64_t task = 0;
	Standalone<StringRef> contents;
};
