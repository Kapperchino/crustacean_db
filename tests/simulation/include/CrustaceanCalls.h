#pragma once
#include "CrustaceanFlow.h"
#include <optional>

class CrustaceanCall : NonCopyable {
public:
	virtual ~CrustaceanCall() {}
	virtual void withhold() = 0;
};

template <class Request>
class CrustaceanRequestCall : public CrustaceanCall {
public:
	explicit CrustaceanRequestCall(Request&& request) : request(std::move(request)) {}
	void withhold() override { request.reply.send(Never()); }

	Request request;
};

template <class Call, class Request, class Context>
class CrustaceanArrivals final : public CrustaceanOperation, public SingleCallback<Request> {
public:
	CrustaceanArrivals(FutureStream<Request> stream, Context context) : stream(stream), context(context) {}
	~CrustaceanArrivals() override {
		if (waker) {
			SingleCallback<Request>::remove();
			crustacean_waker_drop(waker);
		}
	}

	CrustaceanOutcome outcome() override {
		if (arrived) {
			Request request = std::move(*arrived);
			arrived.reset();
			return received(std::move(request));
		}
		if (!stream.isReady()) {
			return { 0, CrustaceanState::Pending, 0, 0 };
		}
		if (stream.isError()) {
			Error error = stream.getError();
			return { 0, CrustaceanState::Failed, uint16_t(error.code()), uint16_t(error.isInjectedFault()) };
		}
		return received(stream.pop());
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			FutureStream<Request>(stream).addCallbackAndClear(this);
		}
	}

	void fire(const Request& request) override {
		arrived.emplace(request);
		wake();
	}
	void fire(Request&& request) override {
		arrived.emplace(std::move(request));
		wake();
	}
	void error(Error) override { wake(); }

private:
	CrustaceanOutcome received(Request&& request) {
		CrustaceanCall* call = new Call(std::move(request), context);
		return { reinterpret_cast<uint64_t>(call), CrustaceanState::Ready, 0, 0 };
	}

	void wake() {
		SingleCallback<Request>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	FutureStream<Request> stream;
	Context context;
	std::optional<Request> arrived;
	CrustaceanWaker* waker = nullptr;
};

template <class Call, class Request, class Context>
CrustaceanOperation* toInbox(FutureStream<Request> stream, Context context) {
	return new CrustaceanArrivals<Call, Request, Context>(stream, context);
}
