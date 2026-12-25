#pragma once
#include "CrustaceanFlow.h"

template <class T>
class CrustaceanRateArrival final : public CrustaceanOperation, public SingleCallback<T> {
public:
	explicit CrustaceanRateArrival(FutureStream<T> stream) : stream(stream) {}
	~CrustaceanRateArrival() override {
		if (waker) {
			SingleCallback<T>::remove();
			crustacean_waker_drop(waker);
		}
	}

	CrustaceanOutcome outcome() override {
		if (!waker && !arrived && !failure.isValid() && stream.isReady()) {
			take();
		}
		if (failure.isValid()) {
			return failed(failure);
		}
		if (arrived) {
			return { reinterpret_cast<uint64_t>(arrived.release()), CrustaceanState::Ready, 0, 0 };
		}
		return { 0, CrustaceanState::Pending, 0, 0 };
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			FutureStream<T>(stream).addCallbackAndClear(this);
		}
	}

	void fire(const T& value) override {
		arrived = std::make_unique<T>(value);
		wake();
	}
	void fire(T&& value) override {
		arrived = std::make_unique<T>(std::move(value));
		wake();
	}
	void error(Error error) override {
		failure = error;
		wake();
	}

private:
	void take() {
		if (stream.isError()) {
			failure = stream.getError();
		} else {
			arrived = std::make_unique<T>(stream.pop());
		}
	}

	void wake() {
		SingleCallback<T>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	FutureStream<T> stream;
	std::unique_ptr<T> arrived;
	Error failure;
	CrustaceanWaker* waker = nullptr;
};

template <class T>
CrustaceanOperation* toArrival(FutureStream<T> stream) {
	return new CrustaceanRateArrival<T>(stream);
}
